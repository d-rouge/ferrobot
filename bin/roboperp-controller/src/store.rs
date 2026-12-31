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

const COLUMNS: &str = "bot_id, owner_id, revision, settings, launch, desired, failure,
    account_id, key_id, exchange_address, exchange_market";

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

/// The part of an exchange account that one bot uses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub account_id: String,
    /// `None` after the user removed the key.
    pub key_id: Option<String>,
    pub address: String,
    pub market: String,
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
    /// Only for a bot that trades on an exchange.
    pub exchange: Option<Binding>,
}

/// Why a bot could not be saved.
#[derive(Debug)]
pub enum SaveError {
    /// The ID belongs to another owner.
    OtherOwner,
    KeyInUse,
    MarketInUse,
    /// Removed while the bot was starting.
    KeyRemoved,
    Database(sqlx::Error),
}

impl From<sqlx::Error> for SaveError {
    fn from(error: sqlx::Error) -> Self {
        let constraint = error
            .as_database_error()
            .and_then(sqlx::error::DatabaseError::constraint);
        match constraint {
            Some("bots_active_key") => Self::KeyInUse,
            Some("bots_active_market") => Self::MarketInUse,
            Some(name) if name.starts_with("bots_key_id") => Self::KeyRemoved,
            _ => Self::Database(error),
        }
    }
}

fn decode(row: &PgRow) -> Result<Bot, sqlx::Error> {
    let desired: String = row.try_get("desired")?;
    let account: Option<String> = row.try_get("account_id")?;
    let exchange = match account {
        Some(account_id) => Some(Binding {
            account_id,
            key_id: row.try_get("key_id")?,
            address: row.try_get("exchange_address")?,
            market: row.try_get("exchange_market")?,
        }),
        None => None,
    };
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
        exchange,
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
        let applied: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM controller._sqlx_migrations WHERE success")
                .fetch_all(&self.0)
                .await
                .map_err(|error| {
                    format!("schema unavailable, run `roboperp-controller migrate`: {error}")
                })?;
        // Each one, because two of them may have been written side by side.
        if MIGRATIONS
            .iter()
            .any(|migration| !applied.contains(&migration.version))
        {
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

    /// Stopped bots that traded this market of this exchange account.
    pub async fn stopped_on(
        &self,
        address: &str,
        market: &str,
        except: &str,
    ) -> Result<Vec<Bot>, sqlx::Error> {
        let sql = format!(
            "SELECT {COLUMNS} FROM controller.bots WHERE exchange_address = $1
             AND exchange_market = $2 AND bot_id <> $3 AND desired = 'stopped'"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(address)
            .bind(market)
            .bind(except)
            .fetch_all(&self.0)
            .await?;
        rows.iter().map(decode).collect()
    }

    /// Save a bot about to start.
    pub async fn save(&self, bot: &Bot) -> Result<(), SaveError> {
        let exchange = bot.exchange.as_ref();
        let result = sqlx::query(
            "INSERT INTO controller.bots
                 (bot_id, owner_id, revision, settings, launch, desired, failure,
                  account_id, key_id, exchange_address, exchange_market)
             VALUES ($1, $2, $3, $4, $5, $6, NULL, $7, $8, $9, $10)
             ON CONFLICT (bot_id) DO UPDATE SET revision = excluded.revision,
                 settings = excluded.settings, launch = excluded.launch,
                 desired = excluded.desired, failure = NULL, updated_at = now(),
                 key_id = excluded.key_id
             WHERE bots.owner_id = excluded.owner_id",
        )
        .bind(&bot.id)
        .bind(&bot.owner)
        .bind(bot.revision)
        .bind(Json(&bot.settings))
        .bind(Json(&bot.launch))
        .bind(bot.desired.as_str())
        .bind(exchange.map(|e| &e.account_id))
        .bind(exchange.and_then(|e| e.key_id.as_ref()))
        .bind(exchange.map(|e| &e.address))
        .bind(exchange.map(|e| &e.market))
        .execute(&self.0)
        .await?;
        if result.rows_affected() == 1 {
            Ok(())
        } else {
            Err(SaveError::OtherOwner)
        }
    }

    /// Exchange bots that may have worked on this day.
    pub(crate) async fn to_audit(
        &self,
        day: chrono::NaiveDate,
    ) -> Result<Vec<String>, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT bot_id FROM controller.bots
             WHERE account_id IS NOT NULL
               AND created_at < ($1 + 1)::timestamp AT TIME ZONE 'UTC'
               AND (desired <> 'stopped' OR updated_at >= $1::timestamp AT TIME ZONE 'UTC')
             ORDER BY bot_id",
        )
        .bind(day)
        .fetch_all(&self.0)
        .await
    }

    /// What an exchange bot saved: its journal, then its last status.
    pub(crate) async fn exchange_ledger(
        &self,
        id: &str,
        binding: &Binding,
    ) -> Result<Option<(Option<Value>, Value)>, sqlx::Error> {
        // The bot names its lease this way.
        let lease = format!(
            "{id}:testnet:{}:exchange:{}",
            binding.market, binding.address
        );
        let row = sqlx::query(
            "SELECT l.checkpoint -> 'risk' AS risk, b.runtime FROM bot.bots b
             LEFT JOIN bot.execution_leases l ON l.lease_id = $2 WHERE b.bot_id = $1",
        )
        .bind(id)
        .bind(lease)
        .fetch_optional(&self.0)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        Ok(Some((row.try_get("risk")?, row.try_get("runtime")?)))
    }

    /// The controller must be able to read what the bots save, and to open the
    /// keys it saved earlier.
    pub(crate) async fn check_exchange(&self, master_key: &str) -> Result<(), String> {
        sqlx::query("SELECT FROM bot.bots, bot.execution_leases LIMIT 1")
            .execute(&self.0)
            .await
            .map_err(|error| format!("the tables of the bots cannot be read: {error}"))?;
        let other: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM controller.exchange_keys WHERE master_key <> $1)",
        )
        .bind(master_key)
        .fetch_one(&self.0)
        .await
        .map_err(|error| error.to_string())?;
        if other {
            return Err("the saved keys were encrypted with another master key".into());
        }
        Ok(())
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
