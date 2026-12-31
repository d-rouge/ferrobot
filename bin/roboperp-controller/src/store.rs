//! What each bot should be doing, kept in the `controller` schema.
use crate::settings::Settings;
use serde_json::Value;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgPoolOptions, PgRow};
use sqlx::types::Json;
use sqlx::{Connection, Row};
use std::str::FromStr;
use std::time::Duration;

static MIGRATIONS: Migrator = sqlx::migrate!("./migrations");

const COLUMNS: &str = "bot_id, owner_id, revision, settings, launch, desired, failure";

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Desired {
    Running,
    Paused,
    Stopped,
}

impl Desired {
    fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Paused => "paused",
            Self::Stopped => "stopped",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Bot {
    pub id: String,
    pub owner: String,
    pub revision: i64,
    pub settings: Settings,
    pub launch: Value,
    pub desired: Desired,
    pub failure: Option<String>,
}

fn decode(row: &PgRow) -> Result<Bot, sqlx::Error> {
    let desired: String = row.try_get("desired")?;
    Ok(Bot {
        id: row.try_get("bot_id")?,
        owner: row.try_get("owner_id")?,
        revision: row.try_get("revision")?,
        settings: row.try_get::<Json<Settings>, _>("settings")?.0,
        launch: row.try_get::<Json<Value>, _>("launch")?.0,
        desired: match desired.as_str() {
            "running" => Desired::Running,
            "paused" => Desired::Paused,
            "stopped" => Desired::Stopped,
            other => return Err(sqlx::Error::Decode(format!("desired state {other}").into())),
        },
        failure: row.try_get("failure")?,
    })
}

/// Create or update the schema with a role that may create objects.
pub async fn migrate(uri: &str) -> Result<(), sqlx::Error> {
    let options = PgConnectOptions::from_str(uri)?.options([("search_path", "controller")]);
    let mut connection = PgConnection::connect_with(&options).await?;
    // Closing the connection releases the lock.
    sqlx::query("SELECT pg_advisory_lock(hashtext('roboperp-controller migrate'))")
        .execute(&mut connection)
        .await?;
    sqlx::query("CREATE SCHEMA IF NOT EXISTS controller")
        .execute(&mut connection)
        .await?;
    MIGRATIONS.run(&mut connection).await?;
    connection.close().await
}

#[derive(Clone)]
pub struct Store(PgPool);

impl Store {
    /// Connections open on demand, so this fails only on an invalid URI.
    pub fn new(uri: &str) -> Result<Self, sqlx::Error> {
        let options = PgConnectOptions::from_str(uri)?
            .application_name("roboperp-controller")
            .options([
                ("lock_timeout", "2s"),
                ("statement_timeout", "5s"),
                ("synchronous_commit", "on"),
            ]);
        Ok(Self(
            PgPoolOptions::new()
                .max_connections(4)
                .acquire_timeout(Duration::from_secs(5))
                .connect_lazy_with(options),
        ))
    }

    pub(crate) fn pool(&self) -> &PgPool {
        &self.0
    }

    pub async fn check_schema(&self) -> Result<(), String> {
        let applied: Option<i64> = sqlx::query_scalar(
            "SELECT max(version) FROM controller._sqlx_migrations WHERE success",
        )
        .fetch_one(&self.0)
        .await
        .map_err(|error| {
            format!("schema unavailable, run `roboperp-controller migrate`: {error}")
        })?;
        if applied < MIGRATIONS.iter().map(|migration| migration.version).max() {
            return Err("schema is out of date, run `roboperp-controller migrate`".into());
        }
        Ok(())
    }

    /// Bots to bring back after a restart of the controller.
    pub async fn active(&self) -> Result<Vec<Bot>, sqlx::Error> {
        let sql = format!(
            "SELECT {COLUMNS} FROM controller.bots
             WHERE desired <> 'stopped' AND failure IS NULL ORDER BY bot_id"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&self.0)
            .await?;
        rows.iter().map(decode).collect()
    }

    pub async fn owned(&self, owner: &str) -> Result<Vec<Bot>, sqlx::Error> {
        let sql =
            format!("SELECT {COLUMNS} FROM controller.bots WHERE owner_id = $1 ORDER BY bot_id");
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(owner)
            .fetch_all(&self.0)
            .await?;
        rows.iter().map(decode).collect()
    }

    /// Look a bot up by ID alone. Callers must compare the owner.
    pub async fn bot(&self, id: &str) -> Result<Option<Bot>, sqlx::Error> {
        let sql = format!("SELECT {COLUMNS} FROM controller.bots WHERE bot_id = $1");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id)
            .fetch_optional(&self.0)
            .await?;
        row.as_ref().map(decode).transpose()
    }

    /// Save a bot about to start. False if the ID belongs to another owner.
    pub async fn save(&self, bot: &Bot) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            "INSERT INTO controller.bots
                 (bot_id, owner_id, revision, settings, launch, desired, failure)
             VALUES ($1, $2, $3, $4, $5, $6, NULL)
             ON CONFLICT (bot_id) DO UPDATE SET revision = excluded.revision,
                 settings = excluded.settings, launch = excluded.launch,
                 desired = excluded.desired, failure = NULL, updated_at = now()
             WHERE bots.owner_id = excluded.owner_id",
        )
        .bind(&bot.id)
        .bind(&bot.owner)
        .bind(bot.revision)
        .bind(Json(&bot.settings))
        .bind(Json(&bot.launch))
        .bind(bot.desired.as_str())
        .execute(&self.0)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn set_desired(&self, id: &str, desired: Desired) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE controller.bots SET desired = $2, failure = NULL, updated_at = now()
             WHERE bot_id = $1",
        )
        .bind(id)
        .bind(desired.as_str())
        .execute(&self.0)
        .await?;
        Ok(())
    }

    pub async fn set_failure(&self, id: &str, reason: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE controller.bots SET failure = $2, updated_at = now()
             WHERE bot_id = $1 AND desired <> 'stopped'",
        )
        .bind(id)
        .bind(reason)
        .execute(&self.0)
        .await?;
        Ok(())
    }
}
