//! Backtests: a queue in the database and the workers that run it, each job in
//! its own `roboperp-bot` process.
pub mod api;
mod history;
mod report;
pub mod runner;
mod store;

use crate::launch::Catalog;
use crate::process::log;
use crate::settings::{backtest_job, BacktestSettings};
use crate::store::Store;
use crate::supervisor::Refusal;
use chrono::{DateTime, Utc};
use runner::{Failure, Progress, Runner};
use serde::Serialize;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use store::{Claim, Finished};
use tokio::sync::watch;
use tokio::time::{interval, sleep, MissedTickBehavior};

/// Waiting and running jobs that one user may have.
const MAX_ACTIVE: i64 = 20;
/// A job whose worker vanished this many times is not tried again.
const MAX_ATTEMPTS: i32 = 3;
const HEARTBEAT: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum State {
    Queued,
    /// Reading missing history from the venue.
    Preparing,
    Running,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, Serialize)]
pub struct Problem {
    code: String,
    message: String,
}

/// What the panel sees in lists. The report and the trades are read apart.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct View {
    backtest_id: String,
    settings: BacktestSettings,
    state: State,
    /// Fraction of the current phase, `null` when the job is not being run.
    progress: Option<f64>,
    created_at: DateTime<Utc>,
    started_at: Option<DateTime<Utc>>,
    finished_at: Option<DateTime<Utc>>,
    error: Option<Problem>,
    summary: Option<Value>,
}

pub struct Backtests {
    store: Store,
    catalog: Catalog,
}

impl Backtests {
    pub fn new(store: Store, catalog: Catalog) -> Arc<Self> {
        Arc::new(Self { store, catalog })
    }

    /// Queue a backtest. Repeating the same request returns the same job.
    pub async fn create(
        &self,
        owner: &str,
        id: &str,
        settings: BacktestSettings,
    ) -> Result<View, Refusal> {
        if let Some(known) = self.store.backtest(owner, id).await? {
            return if known.settings == settings {
                Ok(known)
            } else {
                Err(Refusal::Conflict(
                    "backtest_exists",
                    "this backtest was already created with other settings",
                ))
            };
        }
        let market = self.catalog.terms(&settings.market).await;
        let market = market.map_err(Refusal::Venue)?.ok_or_else(|| {
            Refusal::Invalid(format!("Lighter has no active market {}", settings.market))
        })?;
        let max_leverage = market.pair.max_leverage;
        if u64::from(settings.risk.leverage) > max_leverage {
            return Err(Refusal::Leverage(max_leverage));
        }
        let job = backtest_job(&settings, &market, Utc::now()).map_err(Refusal::Invalid)?;
        let created = self
            .store
            .queue_backtest(owner, id, &settings, &job, MAX_ACTIVE)
            .await?;
        if !created && self.store.active_backtests(owner).await? >= MAX_ACTIVE {
            return Err(Refusal::Conflict(
                "queue_full",
                "too many backtests are waiting, let some finish first",
            ));
        }
        // Without a row the ID belongs to another owner.
        self.get(owner, id).await
    }

    pub async fn get(&self, owner: &str, id: &str) -> Result<View, Refusal> {
        let found = self.store.backtest(owner, id).await?;
        found.ok_or(Refusal::NotFound)
    }

    /// Drop a waiting job, or stop its process and discard what it computed.
    pub async fn cancel(&self, owner: &str, id: &str) -> Result<View, Refusal> {
        self.store.cancel_backtest(owner, id).await?;
        let view = self.get(owner, id).await?;
        if view.state == State::Cancelled {
            Ok(view)
        } else {
            Err(Refusal::Conflict(
                "backtest_finished",
                "the backtest already ended",
            ))
        }
    }

    /// Run jobs one after the other until `stop` changes or closes.
    pub async fn work(
        self: Arc<Self>,
        runner: Arc<Runner>,
        idle: Duration,
        mut stop: watch::Receiver<bool>,
    ) {
        let worker = format!(
            "{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        );
        let mut slot = 0_u64;
        loop {
            // A new name for each job, so a late answer cannot touch another.
            slot += 1;
            let name = format!("{worker}-{slot}");
            let claimed = tokio::select! {
                () = requested(&mut stop) => return,
                claimed = self.store.claim_backtest(&name) => claimed,
            };
            match claimed {
                Ok(Some(claim)) => {
                    if !self.run(&runner, claim, &name, &mut stop).await {
                        return;
                    }
                }
                other => {
                    if let Err(error) = other {
                        log("backtests", &format!("read the queue: {error}"));
                    }
                    tokio::select! {
                        () = requested(&mut stop) => return,
                        () = sleep(idle) => {}
                    }
                }
            }
        }
    }

    /// False when the worker must stop. Dropping the job kills its process.
    async fn run(
        &self,
        runner: &Runner,
        claim: Claim,
        worker: &str,
        stop: &mut watch::Receiver<bool>,
    ) -> bool {
        let id = claim.id.clone();
        let progress = Progress::default();
        let outcome = tokio::select! {
            () = requested(stop) => {
                if let Err(error) = self.store.release_backtest(&id, worker).await {
                    log(&id, &format!("return the backtest to the queue: {error}"));
                }
                return false;
            }
            () = self.follow(&id, worker, &progress) => {
                log(&id, "backtest cancelled");
                return true;
            }
            outcome = self.execute(runner, &claim, &progress) => outcome,
        };
        let finished = match outcome {
            Ok(outcome) => Finished::Completed(outcome),
            Err(failure) => {
                log(&id, &format!("backtest failed: {}", failure.message));
                Finished::Failed(failure)
            }
        };
        // Without the database nobody can read the result anyway. Another
        // attempt repeats the job once the heartbeat is old.
        for _ in 0..10 {
            match self.store.finish_backtest(&id, worker, &finished).await {
                Ok(()) => return true,
                Err(error) => log(&id, &format!("save the backtest: {error}")),
            }
            sleep(Duration::from_secs(3)).await;
        }
        true
    }

    /// Publish the progress. Ends when the job is no longer this worker's.
    async fn follow(&self, id: &str, worker: &str, progress: &Progress) {
        let mut tick = interval(HEARTBEAT);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let (state, fraction) = progress.read();
            match self.store.beat(id, worker, state, fraction).await {
                Ok(true) => {}
                Ok(false) => return,
                Err(error) => log(id, &format!("publish the progress: {error}")),
            }
        }
    }

    async fn execute(
        &self,
        runner: &Runner,
        claim: &Claim,
        progress: &Progress,
    ) -> Result<runner::Outcome, Failure> {
        if claim.attempts > MAX_ATTEMPTS {
            return Err(Failure::new(
                "worker_lost",
                "the worker stopped every time it ran this backtest",
            ));
        }
        let market = self.catalog.terms(&claim.settings.market).await;
        let market = market
            .map_err(|error| Failure::new("venue_unavailable", error))?
            .ok_or_else(|| Failure::new("no_history", "Lighter no longer lists this market"))?;
        runner
            .execute(
                &claim.owner,
                &claim.id,
                claim.job.clone(),
                &market,
                progress,
            )
            .await
    }
}

/// A closed channel means that the controller is gone.
async fn requested(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stop| *stop).await;
}
