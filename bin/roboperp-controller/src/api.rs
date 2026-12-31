//! Private HTTP API for the panel. The panel checks its users first; the
//! controller compares the owner again on every request.
use crate::backtests::{self, Backtests};
use crate::results::{Results, TradePage, TradeView};
use crate::supervisor::{Refusal, Start, Supervisor, View};
use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::{from_fn_with_state, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::sync::Arc;

const MAX_BODY_BYTES: usize = 16 * 1024;
const DEFAULT_PAGE: usize = 50;
const MAX_PAGE: usize = 200;
pub const MIN_TOKEN_LENGTH: usize = 32;

type Shared = Arc<Supervisor>;
pub(crate) type Reply<T> = Result<Json<T>, Refusal>;

fn problem(status: StatusCode, code: &str, message: &str) -> Response {
    (status, Json(json!({"code": code, "message": message}))).into_response()
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        match self {
            Self::NotFound => problem(
                StatusCode::NOT_FOUND,
                "not_found",
                "no such bot or backtest",
            ),
            Self::Leverage(max) => {
                let message = format!("the venue allows leverage up to {max} on this market");
                let body = json!({"code": "leverage_above_venue_max", "message": message,
                    "maxLeverage": max});
                (StatusCode::BAD_REQUEST, Json(body)).into_response()
            }
            Self::NoTrade => problem(StatusCode::NOT_FOUND, "trade_not_found", "no such trade"),
            Self::Invalid(message) => {
                problem(StatusCode::BAD_REQUEST, "invalid_settings", &message)
            }
            Self::Page(message) => problem(StatusCode::BAD_REQUEST, "invalid_page", &message),
            Self::Conflict(code, message) => problem(StatusCode::CONFLICT, code, message),
            Self::Venue(message) => problem(StatusCode::BAD_GATEWAY, "venue_unavailable", &message),
            Self::Ledger(message) => {
                crate::process::log("controller", &format!("ledger: {message}"));
                problem(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "ledger_unreadable",
                    "the saved results of this bot cannot be read",
                )
            }
            Self::Database(error) => {
                crate::process::log("controller", &format!("database: {error}"));
                problem(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "database_unavailable",
                    "the controller cannot reach its database",
                )
            }
        }
    }
}

/// Digests have equal length, so the comparison reveals nothing useful about
/// the token through its timing.
async fn authenticate(State(expected): State<[u8; 32]>, request: Request, next: Next) -> Response {
    let token = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    let valid = token.is_some_and(|token| <[u8; 32]>::from(Sha256::digest(token)) == expected);
    if valid {
        next.run(request).await
    } else {
        problem(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "a valid bearer token is required",
        )
    }
}

/// The ID also names a directory, so nothing else may reach the supervisor.
pub(crate) fn identifiers(owner: &str, bot: &str) -> Result<(), Refusal> {
    let valid = |id: &str| {
        id.len() == 32
            && id
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    };
    if valid(owner) && valid(bot) {
        Ok(())
    } else {
        Err(Refusal::NotFound)
    }
}

async fn markets(State(bots): State<Shared>) -> Reply<serde_json::Value> {
    let reading = bots.markets().await?;
    let items: Vec<_> = reading
        .markets
        .iter()
        .map(|market| json!({"market": market.pair.base, "maxLeverage": market.pair.max_leverage}))
        .collect();
    Ok(Json(json!({"readAt": reading.read_at, "items": items})))
}

async fn list(State(bots): State<Shared>, Path(owner): Path<String>) -> Reply<serde_json::Value> {
    Ok(Json(json!({"items": bots.list(&owner).await?})))
}

async fn read(
    State(bots): State<Shared>,
    Path((owner, bot)): Path<(String, String)>,
) -> Reply<View> {
    identifiers(&owner, &bot)?;
    Ok(Json(bots.get(&owner, &bot).await?))
}

async fn results(
    State(bots): State<Shared>,
    Path((owner, bot)): Path<(String, String)>,
) -> Reply<Results> {
    identifiers(&owner, &bot)?;
    let ledger = bots.ledger(&owner, &bot).await?;
    Ok(Json(ledger.results().map_err(Refusal::Ledger)?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Page {
    pub(crate) before: Option<usize>,
    pub(crate) limit: Option<usize>,
}

pub(crate) fn page_size(limit: Option<usize>) -> Result<usize, Refusal> {
    let limit = limit.unwrap_or(DEFAULT_PAGE);
    if !(1..=MAX_PAGE).contains(&limit) {
        let message = format!("limit must be between 1 and {MAX_PAGE}");
        return Err(Refusal::Page(message));
    }
    Ok(limit)
}

async fn trades(
    State(bots): State<Shared>,
    Path((owner, bot)): Path<(String, String)>,
    page: Result<Query<Page>, QueryRejection>,
) -> Reply<TradePage> {
    identifiers(&owner, &bot)?;
    let Query(page) = page.map_err(|error| Refusal::Page(error.body_text()))?;
    let limit = page_size(page.limit)?;
    let ledger = bots.ledger(&owner, &bot).await?;
    Ok(Json(
        ledger.trades(page.before, limit).map_err(Refusal::Ledger)?,
    ))
}

async fn trade(
    State(bots): State<Shared>,
    Path((owner, bot, trade)): Path<(String, String, String)>,
) -> Reply<TradeView> {
    identifiers(&owner, &bot)?;
    let ledger = bots.ledger(&owner, &bot).await?;
    let trade = ledger.trade(&trade).map_err(Refusal::Ledger)?;
    Ok(Json(trade.ok_or(Refusal::NoTrade)?))
}

async fn start(
    State(bots): State<Shared>,
    Path((owner, bot)): Path<(String, String)>,
    body: Result<Json<Start>, JsonRejection>,
) -> Reply<View> {
    identifiers(&owner, &bot)?;
    let Json(body) = body.map_err(|error| Refusal::Invalid(error.body_text()))?;
    Ok(Json(bots.start(&owner, &bot, body).await?))
}

async fn pause(
    State(bots): State<Shared>,
    Path((owner, bot)): Path<(String, String)>,
) -> Reply<View> {
    identifiers(&owner, &bot)?;
    Ok(Json(bots.set_paused(&owner, &bot, true).await?))
}

async fn resume(
    State(bots): State<Shared>,
    Path((owner, bot)): Path<(String, String)>,
) -> Reply<View> {
    identifiers(&owner, &bot)?;
    Ok(Json(bots.set_paused(&owner, &bot, false).await?))
}

async fn stop(
    State(bots): State<Shared>,
    Path((owner, bot)): Path<(String, String)>,
) -> Reply<View> {
    identifiers(&owner, &bot)?;
    Ok(Json(bots.stop(&owner, &bot).await?))
}

pub fn router(bots: Shared, backtests: Arc<Backtests>, token: &str) -> Router {
    let bot = "/v1/owners/{owner}/bots/{bot}";
    Router::new()
        .route("/v1/markets", get(markets))
        .route("/v1/owners/{owner}/bots", get(list))
        .route(bot, get(read))
        .route(&format!("{bot}/results"), get(results))
        .route(&format!("{bot}/trades"), get(trades))
        .route(&format!("{bot}/trades/{{trade}}"), get(trade))
        .route(&format!("{bot}/start"), post(start))
        .route(&format!("{bot}/pause"), post(pause))
        .route(&format!("{bot}/resume"), post(resume))
        .route(&format!("{bot}/stop"), post(stop))
        .with_state(bots)
        .merge(backtests::api::routes(backtests))
        .fallback(|| async { problem(StatusCode::NOT_FOUND, "not_found", "no such route") })
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        // Outermost, so an unauthenticated request learns nothing.
        .layer(from_fn_with_state(
            <[u8; 32]>::from(Sha256::digest(token)),
            authenticate,
        ))
}
