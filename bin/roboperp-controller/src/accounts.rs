//! Exchange accounts of the users, with one encrypted API key per bot.
//!
//! A key enters once and never leaves: answers carry only its public address,
//! and only the process of the bot that uses it receives it.
use crate::store::Store;
use crate::supervisor::Refusal;
use crate::vault::{Sealed, Vault};
use chrono::{DateTime, Utc};
use hyperliquid::{normalized_address, signer_address, AddressRole, PublicApi};
use secrecy::SecretString;
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgRow;
use sqlx::Row;

/// Generous for a small group of people, and it bounds every answer.
const MAX_ACCOUNTS: i64 = 20;
const MAX_KEYS: i64 = 50;
const MAX_NAME_CHARS: usize = 64;

type Result<T> = std::result::Result<T, Refusal>;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Account {
    pub account_id: String,
    pub name: String,
    pub venue: String,
    pub network: String,
    pub address: String,
    pub created_at: DateTime<Utc>,
    pub keys: Vec<ApiKey>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiKey {
    pub key_id: String,
    pub label: String,
    /// Public address of the API wallet, as the venue lists it.
    pub agent_address: String,
    pub created_at: DateTime<Utc>,
    /// The active bot that signs with it.
    pub used_by_bot: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NewAccount {
    pub name: String,
    pub venue: String,
    pub network: String,
    pub address: String,
}

/// No `Debug`: the key must not reach a log.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NewKey {
    pub label: String,
    pub secret: SecretString,
}

/// What a start needs to know about the chosen account and key.
pub(crate) struct Chosen {
    pub(crate) address: String,
    pub(crate) agent: String,
}

fn new_id() -> std::result::Result<String, Refusal> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(|error| Refusal::Internal(error.to_string()))?;
    Ok(hex::encode(bytes))
}

fn name(text: &str) -> Result<&str> {
    let text = text.trim();
    let length = text.chars().count();
    if length == 0 || length > MAX_NAME_CHARS || text.chars().any(char::is_control) {
        return Err(Refusal::Bad(
            "invalid_name",
            "a name has 1 to 64 characters",
        ));
    }
    Ok(text)
}

/// Ties a ciphertext to its row, owner and account.
fn context(owner: &str, account: &str, key: &str, agent: &str) -> String {
    format!("hyperliquid:testnet:{owner}:{account}:{key}:{agent}")
}

const NO_ACCOUNT: Refusal = Refusal::Missing("account_not_found", "no such account");
const NO_KEY: Refusal = Refusal::Missing("key_not_found", "no such key");

fn account(row: &PgRow) -> std::result::Result<Account, sqlx::Error> {
    Ok(Account {
        account_id: row.try_get("account_id")?,
        name: row.try_get("name")?,
        venue: row.try_get("venue")?,
        network: row.try_get("network")?,
        address: row.try_get("address")?,
        created_at: row.try_get("created_at")?,
        keys: Vec::new(),
    })
}

fn api_key(row: &PgRow) -> std::result::Result<ApiKey, sqlx::Error> {
    Ok(ApiKey {
        key_id: row.try_get("key_id")?,
        label: row.try_get("label")?,
        agent_address: row.try_get("agent_address")?,
        created_at: row.try_get("created_at")?,
        used_by_bot: row.try_get("bot_id")?,
    })
}

/// Turn a violated constraint into its refusal.
fn unique(error: sqlx::Error, refusal: Refusal) -> Refusal {
    match error.as_database_error() {
        Some(database) if database.is_unique_violation() => refusal,
        _ => Refusal::Database(error),
    }
}

impl Store {
    pub(crate) async fn accounts(&self, owner: &str) -> Result<Vec<Account>> {
        let rows = sqlx::query(
            "SELECT account_id, name, venue, network, address, created_at
             FROM controller.exchange_accounts WHERE owner_id = $1
             ORDER BY created_at, account_id",
        )
        .bind(owner)
        .fetch_all(self.pool())
        .await?;
        let mut accounts = rows
            .iter()
            .map(account)
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let rows = sqlx::query(
            "SELECT k.key_id, k.account_id, k.label, k.agent_address, k.created_at, b.bot_id
             FROM controller.exchange_keys k
             LEFT JOIN controller.bots b ON b.key_id = k.key_id AND b.desired <> 'stopped'
             WHERE k.owner_id = $1 ORDER BY k.created_at, k.key_id",
        )
        .bind(owner)
        .fetch_all(self.pool())
        .await?;
        for row in &rows {
            let id: String = row.try_get("account_id")?;
            if let Some(account) = accounts.iter_mut().find(|a| a.account_id == id) {
                account.keys.push(api_key(row)?);
            }
        }
        Ok(accounts)
    }

    pub(crate) async fn create_account(&self, owner: &str, new: &NewAccount) -> Result<Account> {
        match new.network.as_str() {
            "testnet" => {}
            "mainnet" => return Err(Refusal::Mainnet),
            _ => return Err(Refusal::Bad("invalid_network", "the network is testnet")),
        }
        if new.venue != "hyperliquid" {
            return Err(Refusal::Bad("invalid_venue", "the venue is hyperliquid"));
        }
        let address = normalized_address(&new.address).ok_or(Refusal::Bad(
            "invalid_address",
            "an account address is 0x and 40 hexadecimal digits",
        ))?;
        let row = sqlx::query(
            "INSERT INTO controller.exchange_accounts
                 (account_id, owner_id, venue, network, address, name)
             SELECT $1, $2, $3, $4, $5, $6
             WHERE (SELECT count(*) FROM controller.exchange_accounts WHERE owner_id = $2) < $7
             RETURNING account_id, name, venue, network, address, created_at",
        )
        .bind(new_id()?)
        .bind(owner)
        .bind(&new.venue)
        .bind(&new.network)
        .bind(address)
        .bind(name(&new.name)?)
        .bind(MAX_ACCOUNTS)
        .fetch_optional(self.pool())
        .await
        .map_err(|error| {
            unique(
                error,
                Refusal::Conflict("account_exists", "this account is already registered"),
            )
        })?;
        let row = row.ok_or(Refusal::Conflict(
            "limit_reached",
            "too many exchange accounts",
        ))?;
        Ok(account(&row)?)
    }

    /// Only an account without keys that no bot ever used can be removed: its
    /// address is part of the identity of the bot's history.
    pub(crate) async fn delete_account(&self, owner: &str, id: &str) -> Result<()> {
        let deleted = sqlx::query(
            "DELETE FROM controller.exchange_accounts WHERE account_id = $1 AND owner_id = $2",
        )
        .bind(id)
        .bind(owner)
        .execute(self.pool())
        .await
        .map_err(|error| match error.as_database_error() {
            Some(database) if database.is_foreign_key_violation() => Refusal::Conflict(
                "account_in_use",
                "remove its keys first. An account that a bot has used stays registered",
            ),
            _ => Refusal::Database(error),
        })?;
        if deleted.rows_affected() == 0 {
            return Err(NO_ACCOUNT);
        }
        Ok(())
    }

    /// A key that an active bot uses is refused: the bot would keep signing
    /// with it until its next restart, and then fail.
    pub(crate) async fn delete_key(&self, owner: &str, account: &str, id: &str) -> Result<()> {
        let row = sqlx::query(
            "WITH target AS (
                 SELECT k.key_id, EXISTS (SELECT 1 FROM controller.bots b
                     WHERE b.key_id = k.key_id AND b.desired <> 'stopped') AS used
                 FROM controller.exchange_keys k
                 WHERE k.key_id = $1 AND k.account_id = $2 AND k.owner_id = $3
             ), gone AS (
                 DELETE FROM controller.exchange_keys k USING target t
                 WHERE k.key_id = t.key_id AND NOT t.used
             )
             SELECT used FROM target",
        )
        .bind(id)
        .bind(account)
        .bind(owner)
        .fetch_optional(self.pool())
        .await?;
        match row {
            None => Err(NO_KEY),
            Some(row) if row.try_get("used")? => Err(Refusal::Conflict(
                "key_in_use",
                "an active bot uses this key",
            )),
            Some(_) => Ok(()),
        }
    }

    async fn account_address(&self, owner: &str, id: &str) -> Result<String> {
        sqlx::query_scalar(
            "SELECT address FROM controller.exchange_accounts
             WHERE account_id = $1 AND owner_id = $2",
        )
        .bind(id)
        .bind(owner)
        .fetch_optional(self.pool())
        .await?
        .ok_or(NO_ACCOUNT)
    }

    /// The account and the key, if both belong to this owner and together.
    pub(crate) async fn choose(&self, owner: &str, account: &str, key: &str) -> Result<Chosen> {
        let address = self.account_address(owner, account).await?;
        let agent = sqlx::query_scalar(
            "SELECT agent_address FROM controller.exchange_keys
             WHERE key_id = $1 AND account_id = $2 AND owner_id = $3",
        )
        .bind(key)
        .bind(account)
        .bind(owner)
        .fetch_optional(self.pool())
        .await?
        .ok_or(NO_KEY)?;
        Ok(Chosen { address, agent })
    }
}

/// Only the venue knows which API wallets an account has approved, and until when.
pub(crate) async fn authorized(api: &PublicApi, agent: &str, address: &str) -> Result<()> {
    let role = api
        .role(agent)
        .await
        .map_err(|error| Refusal::Venue(error.to_string()))?;
    if role == AddressRole::ApiWalletOf(address.to_owned()) {
        return Ok(());
    }
    Err(Refusal::Bad(
        "key_not_authorized",
        "the account has not authorized this API wallet on testnet",
    ))
}

/// Check a new key with the venue, encrypt it and save it.
pub(crate) async fn add_key(
    store: &Store,
    vault: &Vault,
    api: &PublicApi,
    owner: &str,
    account: &str,
    new: &NewKey,
) -> Result<ApiKey> {
    let label = name(&new.label)?;
    let address = store.account_address(owner, account).await?;
    let agent = signer_address(&new.secret).map_err(|_| {
        Refusal::Bad(
            "invalid_key",
            "a private key is 64 hexadecimal digits, with or without 0x",
        )
    })?;
    // It could withdraw the funds. An API wallet can only trade.
    if agent == address {
        return Err(Refusal::Bad(
            "account_key_refused",
            "this is the key of the account itself, use the key of an API wallet",
        ));
    }
    authorized(api, &agent, &address).await?;
    let id = new_id()?;
    let sealed = vault
        .seal(&new.secret, &context(owner, account, &id, &agent))
        .map_err(Refusal::Internal)?;
    let row = sqlx::query(
        "INSERT INTO controller.exchange_keys
             (key_id, account_id, owner_id, label, agent_address, master_key, nonce, ciphertext)
         SELECT $1, $2, $3, $4, $5, $6, $7, $8
         WHERE (SELECT count(*) FROM controller.exchange_keys WHERE account_id = $2) < $9
         RETURNING key_id, label, agent_address, created_at, NULL::text AS bot_id",
    )
    .bind(id)
    .bind(account)
    .bind(owner)
    .bind(label)
    .bind(agent)
    .bind(sealed.master_key)
    .bind(sealed.nonce)
    .bind(sealed.ciphertext)
    .bind(MAX_KEYS)
    .fetch_optional(store.pool())
    .await
    .map_err(|error| {
        unique(
            error,
            Refusal::Conflict("key_exists", "this API wallet is already registered"),
        )
    })?;
    let row = row.ok_or(Refusal::Conflict("limit_reached", "too many keys"))?;
    Ok(api_key(&row)?)
}

/// Decrypt a key for the process that is about to use it.
pub(crate) async fn open_key(
    store: &Store,
    vault: &Vault,
    owner: &str,
    account: &str,
    key: &str,
) -> std::result::Result<SecretString, String> {
    let row = sqlx::query(
        "SELECT agent_address, master_key, nonce, ciphertext FROM controller.exchange_keys
         WHERE key_id = $1 AND account_id = $2 AND owner_id = $3",
    )
    .bind(key)
    .bind(account)
    .bind(owner)
    .fetch_optional(store.pool())
    .await
    .map_err(|error| format!("read the key: {error}"))?
    .ok_or("the key of this bot was removed")?;
    let field = |error: sqlx::Error| format!("read the key: {error}");
    let agent: String = row.try_get("agent_address").map_err(field)?;
    let sealed = Sealed {
        master_key: row.try_get("master_key").map_err(field)?,
        nonce: row.try_get("nonce").map_err(field)?,
        ciphertext: row.try_get("ciphertext").map_err(field)?,
    };
    vault.open(&sealed, &context(owner, account, key, &agent))
}
