//! Typed `/info` reads. Hot paths prefer the socket; static metadata uses HTTP.

use super::*;

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotAccountState {
    pub balances: Vec<hypercore::UserBalance>,
    #[serde(default)]
    pub token_to_available_after_maintenance: Option<Vec<(usize, Decimal)>>,
}

impl HyperliquidConnection {
    /// Perpetual market metadata (size decimals, asset index, max leverage).
    pub async fn perps(&self) -> Result<Vec<PerpMarket>, TransportError> {
        self.inner
            .http
            .perps()
            .await
            .map_err(|error| classify_message(&error.to_string()))
    }

    /// Builder-deployed perpetual DEXes (HIP-3), excluding the main DEX.
    pub async fn perp_dexes(&self) -> Result<Vec<hypercore::Dex>, TransportError> {
        self.inner
            .http
            .perp_dexes()
            .await
            .map_err(|error| classify_message(&error.to_string()))
    }

    /// Mid prices for every main-DEX market.
    pub async fn all_mids(&self) -> Result<HashMap<String, Decimal>, TransportError> {
        let value = self.info(json!({ "type": "allMids" })).await?;
        parse_value(value)
    }

    /// Role of an address (`user`, `agent`, `vault`, `subAccount`, `missing`).
    pub async fn user_role(&self, user: Address) -> Result<hypercore::UserRole, TransportError> {
        let value = self
            .info(json!({ "type": "userRole", "user": user.to_string() }))
            .await?;
        parse_value(value)
    }

    /// Verify that the signing key may act for `account`.
    ///
    /// Accepts an approved agent whose owner is `account`, or the account's own
    /// key. Vaults, subaccounts and unrelated agents are rejected before any
    /// write is attempted.
    pub async fn verify_signer(&self, account: Address) -> Result<(), TransportError> {
        let signer = self.signer()?.address();
        match self.user_role(signer).await? {
            hypercore::UserRole::Agent { user } if user == account => Ok(()),
            hypercore::UserRole::User if signer == account => Ok(()),
            other => Err(TransportError::Signing {
                message: summarize(&format!(
                    "signing key {signer} is not an agent for account {account}: {other:?}"
                )),
            }),
        }
    }

    /// Spot tokens (needed to resolve the USDC collateral of a unified account).
    pub async fn spot_tokens(&self) -> Result<Vec<hypercore::SpotToken>, TransportError> {
        self.inner
            .http
            .spot_tokens()
            .await
            .map_err(|error| classify_message(&error.to_string()))
    }

    pub async fn canonical_usdc_index(&self) -> Result<usize, TransportError> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Token {
            name: String,
            index: usize,
            #[serde(default)]
            is_canonical: bool,
        }
        #[derive(serde::Deserialize)]
        struct SpotMeta {
            tokens: Vec<Token>,
        }
        let meta: SpotMeta = parse_value(self.info(json!({"type": "spotMeta"})).await?)?;
        let mut canonical = meta
            .tokens
            .iter()
            .filter(|token| token.name == "USDC" && token.is_canonical);
        match (canonical.next(), canonical.next()) {
            (Some(token), None) => Ok(token.index),
            _ => Err(TransportError::Malformed {
                message: "canonical USDC token is unverified".into(),
            }),
        }
    }

    /// Account abstraction mode (`standard`, `unifiedAccount`, `portfolioMargin`).
    pub async fn abstraction_mode(&self, user: Address) -> Result<AbstractionMode, TransportError> {
        let value = self
            .info(json!({ "type": "userAbstraction", "user": user.to_string() }))
            .await?;
        let mode: String = parse_value(value)?;
        AbstractionMode::from_api_str(&mode)
            .map_err(|message| TransportError::Malformed { message })
    }

    /// Perpetual clearinghouse state.
    pub async fn clearinghouse_state(
        &self,
        user: Address,
    ) -> Result<ClearinghouseState, TransportError> {
        self.clearinghouse_state_for(user, None).await
    }

    /// Clearinghouse state for a specific DEX (`None` is the main DEX).
    pub async fn clearinghouse_state_for(
        &self,
        user: Address,
        dex: Option<String>,
    ) -> Result<ClearinghouseState, TransportError> {
        let mut body = json!({ "type": "clearinghouseState", "user": user.to_string() });
        if let Some(dex) = dex {
            if let Some(object) = body.as_object_mut() {
                object.insert("dex".to_string(), json!(dex));
            }
        }
        let value = self.info(body).await?;
        parse_value(value)
    }

    /// Resting orders (`frontendOpenOrders`), including trigger metadata.
    pub async fn open_orders(&self, user: Address) -> Result<Vec<BasicOrder>, TransportError> {
        let value = self
            .info(json!({ "type": "frontendOpenOrders", "user": user.to_string() }))
            .await?;
        parse_value(value)
    }

    /// Spot token balances (unified-account collateral lives here).
    pub async fn user_balances(
        &self,
        user: Address,
    ) -> Result<Vec<hypercore::UserBalance>, TransportError> {
        Ok(self.spot_account_state(user).await?.balances)
    }

    pub(crate) async fn spot_account_state(
        &self,
        user: Address,
    ) -> Result<SpotAccountState, TransportError> {
        let value = self
            .info(json!({ "type": "spotClearinghouseState", "user": user.to_string() }))
            .await?;
        parse_value(value)
    }

    pub(crate) async fn funding_rates(
        &self,
        market: &str,
        from: u64,
        through: u64,
    ) -> Result<Vec<hypercore::FundingRate>, TransportError> {
        parse_value(self.info(json!({"type": "fundingHistory", "coin": market, "startTime": from, "endTime": through})).await?)
    }

    /// Order status by client order id (`None` when the venue knows no such order).
    pub async fn order_status_by_cloid(
        &self,
        user: Address,
        cloid: Cloid,
    ) -> Result<Option<hypercore::OrderUpdate<BasicOrder>>, TransportError> {
        let value = self
            .info(json!({
                "type": "orderStatus",
                "user": user.to_string(),
                "oid": format_cloid(&cloid),
            }))
            .await?;
        parse_order_status(value)
    }

    /// Order status by venue order id.
    pub async fn order_status_by_oid(
        &self,
        user: Address,
        oid: u64,
    ) -> Result<Option<hypercore::OrderUpdate<BasicOrder>>, TransportError> {
        let value = self
            .info(json!({
                "type": "orderStatus",
                "user": user.to_string(),
                "oid": oid,
            }))
            .await?;
        parse_order_status(value)
    }

    /// Recent order history (up to the venue's 2000-order window).
    pub async fn historical_orders(
        &self,
        user: Address,
    ) -> Result<Vec<hypercore::OrderUpdate<BasicOrder>>, TransportError> {
        let value = self
            .info(json!({
                "type": "historicalOrders",
                "user": user.to_string(),
            }))
            .await?;
        parse_value(value)
    }

    /// Per-DEX account states from `webData3` (index 0 is the main DEX).
    pub async fn perp_dex_states(&self, user: Address) -> Result<Vec<Value>, TransportError> {
        let value = self
            .info(json!({
                "type": "webData3",
                "user": user.to_string(),
            }))
            .await?;
        value
            .get("perpDexStates")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| TransportError::Malformed {
                message: "webData3.perpDexStates is missing".to_string(),
            })
    }

    /// Fills for a time window (inclusive), indexed asynchronously by the venue.
    pub async fn user_fills_by_time(
        &self,
        user: Address,
        start_time: u64,
        end_time: u64,
    ) -> Result<Vec<Fill>, TransportError> {
        let value = self
            .info(json!({
                "type": "userFillsByTime",
                "user": user.to_string(),
                "startTime": start_time,
                "endTime": end_time,
            }))
            .await?;
        parse_value(value)
    }

    /// Funding payments for a time window.
    pub async fn user_funding(
        &self,
        user: Address,
        start_time: u64,
        end_time: u64,
    ) -> Result<Vec<UserFundingEntry>, TransportError> {
        let value = self
            .info(json!({
                "type": "userFunding",
                "user": user.to_string(),
                "startTime": start_time,
                "endTime": end_time,
            }))
            .await?;
        parse_value(value)
    }

    /// Non-funding ledger updates (deposits, withdrawals, transfers) for a
    /// time window.
    pub async fn user_non_funding_ledger_updates(
        &self,
        user: Address,
        start_time: u64,
        end_time: u64,
    ) -> Result<Vec<Value>, TransportError> {
        let value = self
            .info(json!({
                "type": "userNonFundingLedgerUpdates",
                "user": user.to_string(),
                "startTime": start_time,
                "endTime": end_time,
            }))
            .await?;
        parse_value(value)
    }

    /// L2 order book snapshot for one coin.
    pub async fn l2_book(&self, coin: &str) -> Result<L2Book, TransportError> {
        let value = self.info(json!({ "type": "l2Book", "coin": coin })).await?;
        parse_value(value)
    }

    /// Historical candles (used to warm the cache before the stream starts).
    pub async fn candle_snapshot(
        &self,
        coin: &str,
        interval: CandleInterval,
        start_time: u64,
        end_time: u64,
    ) -> Result<Vec<Candle>, TransportError> {
        let value = self
            .info(json!({
                "type": "candleSnapshot",
                "req": {
                    "coin": coin,
                    "interval": interval.to_string(),
                    "startTime": start_time,
                    "endTime": end_time,
                }
            }))
            .await?;
        parse_value(value)
    }
}

/// Unwrap the `{"type": ..., "data": ...}` envelope used by WS info replies.
pub(super) fn unwrap_info(value: Value) -> Value {
    match value {
        Value::Object(mut map) => map.remove("data").unwrap_or(Value::Object(map)),
        other => other,
    }
}

pub(super) fn parse_value<T: DeserializeOwned>(value: Value) -> Result<T, TransportError> {
    serde_json::from_value(value).map_err(|error| TransportError::Malformed {
        message: format!("unexpected response shape: {error}"),
    })
}

pub(super) fn parse_order_status(
    value: Value,
) -> Result<Option<hypercore::OrderUpdate<BasicOrder>>, TransportError> {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase", tag = "status")]
    enum OrderStatusResponse {
        Order {
            order: hypercore::OrderUpdate<BasicOrder>,
        },
        UnknownOid,
    }
    match parse_value::<OrderStatusResponse>(value)? {
        OrderStatusResponse::Order { order } => Ok(Some(order)),
        OrderStatusResponse::UnknownOid => Ok(None),
    }
}
