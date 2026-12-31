//! What the controller needs to run bots on Hyperliquid testnet. Without it
//! only paper bots are available.
use crate::accounts::{self, ApiKey, Chosen, NewKey};
use crate::launch::{Catalog, Config};
use crate::process::Program;
use crate::store::{Bot, Store};
use crate::supervisor::Refusal;
use crate::vault::Vault;
use domain::Decimal;
use hyperliquid::{Endpoints, PublicApi};
use secrecy::{ExposeSecret, SecretString};
use serde_json::json;
use std::path::{Path, PathBuf};

pub struct Exchange {
    vault: Vault,
    api: PublicApi,
    /// Where this process and the bots count their requests, whose limit is per
    /// address.
    request_budget: PathBuf,
    pub(crate) catalog: Catalog,
    /// Login of the bots. Its role cannot read the controller's schema.
    bot_database: SecretString,
    api_url: Option<String>,
    /// Every bot keeps one WebSocket open to Hyperliquid.
    pub(crate) max_bots: usize,
}

impl Exchange {
    /// `api_url` replaces the public address of the testnet API.
    pub fn new(
        master_key: &SecretString,
        bot_database: SecretString,
        api_url: Option<String>,
        max_bots: usize,
        state_dir: &Path,
    ) -> Result<Self, String> {
        let endpoints = match &api_url {
            Some(url) => Endpoints::at(url).map_err(|error| error.to_string())?,
            None => Endpoints::testnet(),
        };
        std::fs::create_dir_all(state_dir)
            .map_err(|error| format!("create the state directory: {error}"))?;
        let request_budget = state_dir.join("hyperliquid-request-budget");
        let api = PublicApi::new(&endpoints, &request_budget).map_err(|error| error.to_string())?;
        Ok(Self {
            vault: Vault::new(master_key)?,
            catalog: Catalog::new(crate::launch::Source::Hyperliquid(api.clone())),
            api,
            bot_database,
            api_url,
            max_bots,
            request_budget,
        })
    }

    /// Refuse to work with a database that this controller cannot use.
    pub async fn check(&self, store: &Store) -> Result<(), String> {
        store.check_exchange(self.vault.fingerprint()).await
    }

    pub(crate) async fn check_key(&self, chosen: &Chosen) -> Result<(), Refusal> {
        accounts::authorized(&self.api, &chosen.agent, &chosen.address).await
    }

    pub(crate) async fn add_key(
        &self,
        store: &Store,
        owner: &str,
        account: &str,
        new: &NewKey,
    ) -> Result<ApiKey, Refusal> {
        accounts::add_key(store, &self.vault, &self.api, owner, account, new).await
    }

    pub(crate) async fn taker_fee(&self, address: &str) -> Result<Decimal, Refusal> {
        self.api
            .taker_fee(address)
            .await
            .map_err(|error| Refusal::Venue(error.to_string()))
    }

    /// The key is decrypted here, once for each launch, and handed to the
    /// process through its standard input.
    pub(crate) async fn program(
        &self,
        config: &Config,
        store: &Store,
        bot: &Bot,
    ) -> Result<Program, String> {
        let binding = bot.exchange.as_ref().ok_or("the bot has no account")?;
        let key = binding.key_id.as_ref().ok_or(
            "the key of this bot was removed. Stop the bot, choose another key and start it again",
        )?;
        let secret =
            accounts::open_key(store, &self.vault, &bot.owner, &binding.account_id, key).await?;
        let mut launch = json!({
            "config": bot.launch,
            "account": binding.address,
            "secret": secret.expose_secret(),
            "database_url": self.bot_database.expose_secret(),
            "request_budget": self.request_budget,
        });
        if let (Some(url), Some(fields)) = (&self.api_url, launch.as_object_mut()) {
            fields.insert("api_url".into(), json!(url));
        }
        let args = ["--mode", "exchange", "--supervised", "--start-paused"];
        Ok(Program {
            args: args.iter().map(Into::into).collect(),
            envs: vec![
                // Bots signing with the same key must find each other here.
                (
                    "ROBOPER_SIGNER_LOCK_DIR",
                    config.state_dir.join("signer-locks").into(),
                ),
                (
                    "ROBOPER_AUDIT_DIR",
                    config.state_dir.join(&bot.id).join("audit-spool").into(),
                ),
                // The bot refuses to run if its configuration disagrees.
                ("HYPERLIQUID_NETWORK", "testnet".into()),
            ],
            input: SecretString::new(format!("{launch}\n")),
        })
    }

    pub(crate) fn bot_database(&self) -> &SecretString {
        &self.bot_database
    }
}
