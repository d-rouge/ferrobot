//! Routes of the backtests, below the token check of [`crate::api`].
use super::store::Output;
use super::{Backtests, View};
use crate::api::{identifiers, page_size, Page, Reply};
use crate::settings::BacktestSettings;
use crate::supervisor::Refusal;
use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

type Shared = Arc<Backtests>;
type Target = Path<(String, String)>;

pub(crate) fn routes(backtests: Shared) -> Router {
    let backtest = "/v1/owners/{owner}/backtests/{backtest}";
    Router::new()
        .route("/v1/owners/{owner}/backtests", get(list))
        .route(backtest, get(read).put(create))
        .route(&format!("{backtest}/cancel"), post(cancel))
        .route(&format!("{backtest}/report"), get(report))
        .route(&format!("{backtest}/trades"), get(trades))
        .with_state(backtests)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct After {
    before: Option<String>,
    limit: Option<usize>,
}

async fn list(
    State(backtests): State<Shared>,
    Path(owner): Path<String>,
    page: Result<Query<After>, QueryRejection>,
) -> Reply<Value> {
    let Query(page) = page.map_err(|error| Refusal::Page(error.body_text()))?;
    let limit = page_size(page.limit)?;
    if let Some(before) = &page.before {
        identifiers(&owner, before)?;
    }
    // One more than asked, to know whether another page follows.
    let mut items = backtests
        .store
        .backtests(&owner, page.before.as_deref(), limit as i64 + 1)
        .await?;
    let more = items.len() > limit;
    items.truncate(limit);
    let next = items.last().filter(|_| more).map(|last| &last.backtest_id);
    Ok(Json(json!({"items": items, "next": next})))
}

async fn create(
    State(backtests): State<Shared>,
    Path((owner, id)): Target,
    body: Result<Json<BacktestSettings>, JsonRejection>,
) -> Reply<View> {
    identifiers(&owner, &id)?;
    let Json(settings) = body.map_err(|error| Refusal::Invalid(error.body_text()))?;
    Ok(Json(backtests.create(&owner, &id, settings).await?))
}

async fn read(State(backtests): State<Shared>, Path((owner, id)): Target) -> Reply<View> {
    identifiers(&owner, &id)?;
    Ok(Json(backtests.get(&owner, &id).await?))
}

async fn cancel(State(backtests): State<Shared>, Path((owner, id)): Target) -> Reply<View> {
    identifiers(&owner, &id)?;
    Ok(Json(backtests.cancel(&owner, &id).await?))
}

async fn report(State(backtests): State<Shared>, Path((owner, id)): Target) -> Reply<Value> {
    identifiers(&owner, &id)?;
    Ok(Json(output(&backtests, &owner, &id, Output::Report).await?))
}

async fn trades(
    State(backtests): State<Shared>,
    Path((owner, id)): Target,
    page: Result<Query<Page>, QueryRejection>,
) -> Reply<Value> {
    identifiers(&owner, &id)?;
    let Query(page) = page.map_err(|error| Refusal::Page(error.body_text()))?;
    let limit = page_size(page.limit)?;
    let Value::Array(mut trades) = output(&backtests, &owner, &id, Output::Trades).await? else {
        return Err(Refusal::Ledger("the saved trades are not a list".into()));
    };
    // The number of a trade is its position from 1.
    let older = page
        .before
        .map_or(trades.len(), |number| number.saturating_sub(1));
    trades.truncate(older);
    let first = trades.len().saturating_sub(limit);
    let next = (first > 0).then_some(first + 1);
    let items: Vec<Value> = trades.drain(first..).rev().collect();
    Ok(Json(json!({"items": items, "next": next})))
}

async fn output(
    backtests: &Backtests,
    owner: &str,
    id: &str,
    column: Output,
) -> Result<Value, Refusal> {
    if let Some(value) = backtests.store.backtest_output(owner, id, column).await? {
        return Ok(value);
    }
    backtests.get(owner, id).await?;
    Err(Refusal::Conflict(
        "backtest_not_completed",
        "only a completed backtest has results",
    ))
}
