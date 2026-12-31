//! The queue, in the `controller` schema.
use super::{report::Outcome, runner::Failure, Problem, State, View};
use crate::settings::BacktestSettings;
use crate::store::Store;
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::types::Json;
use sqlx::{AssertSqlSafe, Row};

const COLUMNS: &str = "backtest_id, settings, state, progress, created_at, started_at, \
     finished_at, error_code, error, summary";
/// Seconds after which a silent worker is considered lost.
const LEASE: i32 = 60;

pub(super) struct Claim {
    pub(super) id: String,
    pub(super) owner: String,
    pub(super) settings: BacktestSettings,
    pub(super) job: Value,
    pub(super) attempts: i32,
}

pub(super) enum Finished {
    Completed(Outcome),
    Failed(Failure),
}

fn state(name: &str) -> Result<State, sqlx::Error> {
    Ok(match name {
        "queued" => State::Queued,
        "preparing" => State::Preparing,
        "running" => State::Running,
        "completed" => State::Completed,
        "failed" => State::Failed,
        "cancelled" => State::Cancelled,
        other => {
            return Err(sqlx::Error::Decode(
                format!("backtest state {other}").into(),
            ))
        }
    })
}

fn decode(row: &PgRow) -> Result<View, sqlx::Error> {
    let state = state(row.try_get("state")?)?;
    let code: Option<String> = row.try_get("error_code")?;
    let message: Option<String> = row.try_get("error")?;
    let active = matches!(state, State::Preparing | State::Running);
    Ok(View {
        backtest_id: row.try_get("backtest_id")?,
        settings: row.try_get::<Json<_>, _>("settings")?.0,
        state,
        progress: active.then(|| row.try_get("progress")).transpose()?,
        created_at: row.try_get("created_at")?,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
        error: code.map(|code| Problem {
            code,
            message: message.unwrap_or_default(),
        }),
        summary: row.try_get::<Option<Json<_>>, _>("summary")?.map(|s| s.0),
    })
}

impl Store {
    pub(super) async fn backtest(
        &self,
        owner: &str,
        id: &str,
    ) -> Result<Option<View>, sqlx::Error> {
        let sql = format!(
            "SELECT {COLUMNS} FROM controller.backtests WHERE owner_id = $1 AND backtest_id = $2"
        );
        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(owner)
            .bind(id)
            .fetch_optional(self.pool())
            .await?;
        row.as_ref().map(decode).transpose()
    }

    /// Newest first, starting after the backtest `before`.
    pub(super) async fn backtests(
        &self,
        owner: &str,
        before: Option<&str>,
        limit: i64,
    ) -> Result<Vec<View>, sqlx::Error> {
        let sql = format!(
            "SELECT {COLUMNS} FROM controller.backtests
             WHERE owner_id = $1 AND ($2::text IS NULL OR (created_at, backtest_id) <
                 (SELECT created_at, backtest_id FROM controller.backtests
                  WHERE owner_id = $1 AND backtest_id = $2))
             ORDER BY created_at DESC, backtest_id DESC LIMIT $3"
        );
        let rows = sqlx::query(AssertSqlSafe(sql))
            .bind(owner)
            .bind(before)
            .bind(limit)
            .fetch_all(self.pool())
            .await?;
        rows.iter().map(decode).collect()
    }

    /// One of the columns filled at the end: `None` before, and for an unknown
    /// ID.
    pub(super) async fn backtest_output(
        &self,
        owner: &str,
        id: &str,
        column: Output,
    ) -> Result<Option<Value>, sqlx::Error> {
        let column = match column {
            Output::Report => "report",
            Output::Trades => "trades",
        };
        let sql = format!(
            "SELECT {column} FROM controller.backtests
             WHERE owner_id = $1 AND backtest_id = $2 AND state = 'completed'"
        );
        let value = sqlx::query_scalar::<_, Json<Value>>(AssertSqlSafe(sql))
            .bind(owner)
            .bind(id)
            .fetch_optional(self.pool())
            .await?;
        Ok(value.map(|value| value.0))
    }

    pub(super) async fn active_backtests(&self, owner: &str) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT count(*) FROM controller.backtests
             WHERE owner_id = $1 AND state IN ('queued', 'preparing', 'running')",
        )
        .bind(owner)
        .fetch_one(self.pool())
        .await
    }

    /// False if the ID exists or the owner already has `limit` active jobs.
    pub(super) async fn queue_backtest(
        &self,
        owner: &str,
        id: &str,
        settings: &BacktestSettings,
        job: &Value,
        limit: i64,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            "INSERT INTO controller.backtests (backtest_id, owner_id, settings, job)
             SELECT $1, $2, $3, $4 WHERE (SELECT count(*) FROM controller.backtests
                 WHERE owner_id = $2 AND state IN ('queued', 'preparing', 'running')) < $5
             ON CONFLICT (backtest_id) DO NOTHING",
        )
        .bind(id)
        .bind(owner)
        .bind(Json(settings))
        .bind(Json(job))
        .bind(limit)
        .execute(self.pool())
        .await?;
        Ok(result.rows_affected() == 1)
    }

    pub(super) async fn cancel_backtest(&self, owner: &str, id: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE controller.backtests SET state = 'cancelled', finished_at = now()
             WHERE owner_id = $1 AND backtest_id = $2
                 AND state IN ('queued', 'preparing', 'running')",
        )
        .bind(owner)
        .bind(id)
        .execute(self.pool())
        .await?;
        Ok(())
    }

    /// Take the oldest job that waits or that lost its worker.
    pub(super) async fn claim_backtest(&self, worker: &str) -> Result<Option<Claim>, sqlx::Error> {
        let row = sqlx::query(
            "UPDATE controller.backtests SET state = 'preparing', progress = 0, worker = $1,
                 heartbeat_at = now(), started_at = now(), attempts = attempts + 1
             WHERE backtest_id = (SELECT backtest_id FROM controller.backtests
                 WHERE state = 'queued' OR (state IN ('preparing', 'running')
                     AND heartbeat_at < now() - make_interval(secs => $2))
                 ORDER BY created_at, backtest_id LIMIT 1 FOR UPDATE SKIP LOCKED)
             RETURNING backtest_id, owner_id, settings, job, attempts",
        )
        .bind(worker)
        .bind(f64::from(LEASE))
        .fetch_optional(self.pool())
        .await?;
        row.map(|row| {
            Ok(Claim {
                id: row.try_get("backtest_id")?,
                owner: row.try_get("owner_id")?,
                settings: row.try_get::<Json<_>, _>("settings")?.0,
                job: row.try_get::<Json<_>, _>("job")?.0,
                attempts: row.try_get("attempts")?,
            })
        })
        .transpose()
    }

    /// False if the job was cancelled or given to another worker.
    pub(super) async fn beat(
        &self,
        id: &str,
        worker: &str,
        state: State,
        progress: f64,
    ) -> Result<bool, sqlx::Error> {
        let state = if state == State::Running {
            "running"
        } else {
            "preparing"
        };
        let result = sqlx::query(
            "UPDATE controller.backtests SET state = $3, progress = $4, heartbeat_at = now()
             WHERE backtest_id = $1 AND worker = $2 AND state IN ('preparing', 'running')",
        )
        .bind(id)
        .bind(worker)
        .bind(state)
        .bind(progress)
        .execute(self.pool())
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Put a job back, because its worker stops on request.
    pub(super) async fn release_backtest(&self, id: &str, worker: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE controller.backtests SET state = 'queued', worker = NULL,
                 started_at = NULL, attempts = attempts - 1
             WHERE backtest_id = $1 AND worker = $2 AND state IN ('preparing', 'running')",
        )
        .bind(id)
        .bind(worker)
        .execute(self.pool())
        .await?;
        Ok(())
    }

    /// Save the end of a job, unless it was cancelled in the meantime.
    pub(super) async fn finish_backtest(
        &self,
        id: &str,
        worker: &str,
        finished: &Finished,
    ) -> Result<(), sqlx::Error> {
        let (state, failure, outcome) = match finished {
            Finished::Completed(outcome) => ("completed", None, Some(outcome)),
            Finished::Failed(failure) => ("failed", Some(failure), None),
        };
        sqlx::query(
            "UPDATE controller.backtests SET state = $3, finished_at = now(), error_code = $4,
                 error = $5, summary = $6, report = $7, trades = $8
             WHERE backtest_id = $1 AND worker = $2 AND state IN ('preparing', 'running')",
        )
        .bind(id)
        .bind(worker)
        .bind(state)
        .bind(failure.map(|failure| failure.code))
        .bind(failure.map(|failure| failure.message.as_str()))
        .bind(outcome.map(|outcome| Json(&outcome.summary)))
        .bind(outcome.map(|outcome| Json(&outcome.report)))
        .bind(outcome.map(|outcome| Json(&outcome.trades)))
        .execute(self.pool())
        .await?;
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) enum Output {
    Report,
    Trades,
}
