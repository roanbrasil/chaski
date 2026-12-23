//! Ledger of external actions: `/admin/v1/actions/{ns}` and `/admin/v1/actions/{ns}/{action_id}`.
//!
//! Permissions are those of publishing to the stream `_actions`, with the tool name as the event
//! type, `action.vote` to vote, or `action.resolved` to settle an uncertain action. Reading needs its history.
use std::collections::BTreeSet;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use chaski_core::actions::{
    ACTIONS_RESOURCE, ActionError, ActionLedger, ActionRecord, ActionStatus, BeginAction, Begun,
    RESOLVED_EVENT, VOTE_EVENT,
};
use chaski_core::normalize_namespace;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::boundary::{Caller, auth_error_response};

type Ledger = State<Arc<ActionLedger>>;

/// Builds the action router. Its handlers authorize themselves: the tool is in the body.
pub(crate) fn router(ledger: Arc<ActionLedger>) -> Router {
    Router::new()
        .route("/admin/v1/actions/{ns}", get(list).post(begin))
        .route("/admin/v1/actions/{ns}/{action_id}", get(read))
        .route("/admin/v1/actions/{ns}/{action_id}/finish", post(finish))
        .route("/admin/v1/actions/{ns}/{action_id}/resolve", post(resolve))
        .route("/admin/v1/actions/{ns}/{action_id}/vote", post(vote))
        .with_state(ledger)
}

async fn may_write(caller: &Caller, ns: &str, event_type: &str) -> Result<(), Response> {
    let types = BTreeSet::from([event_type.to_owned()]);
    caller
        .check_event_types(ns, ACTIONS_RESOURCE, &types)
        .await
        .map_err(|e| auth_error_response(&e))
}

async fn may_read(caller: &Caller, ns: &str) -> Result<(), Response> {
    caller
        .check_history(ns, ACTIONS_RESOURCE)
        .await
        .map_err(|e| auth_error_response(&e))
}

fn answer<T>(done: Result<T, ActionError>) -> Result<T, Response> {
    done.map_err(|error| {
        let status = match error {
            ActionError::Invalid(_) => StatusCode::BAD_REQUEST,
            ActionError::NotFound(_) => StatusCode::NOT_FOUND,
            ActionError::Conflict(_) => StatusCode::CONFLICT,
            ActionError::Storage(_) => StatusCode::SERVICE_UNAVAILABLE,
        };
        (status, Json(json!({ "error": error.to_string() }))).into_response()
    })
}

/// Reads the ledger off the async threads.
async fn run<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, ActionError> + Send + 'static,
) -> Result<T, Response> {
    let done = tokio::task::spawn_blocking(work).await;
    answer(done.unwrap_or_else(|e| Err(ActionError::Storage(e.to_string()))))
}

async fn begin(
    Extension(caller): Extension<Caller>,
    State(ledger): Ledger,
    Path(ns): Path<String>,
    Json(body): Json<BeginAction>,
) -> Result<Json<Begun>, Response> {
    let ns = normalize_namespace(&ns);
    may_write(&caller, &ns, &body.tool).await?;
    let executor = caller.principal().subject;
    answer(ledger.begin(&ns, &executor, &body).await).map(Json)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FinishBody {
    token: String,
    happened: bool,
    #[serde(default)]
    result: Value,
}

async fn finish(
    Extension(caller): Extension<Caller>,
    State(ledger): Ledger,
    Path((ns, id)): Path<(String, String)>,
    Json(body): Json<FinishBody>,
) -> Result<Json<ActionRecord>, Response> {
    let ns = normalize_namespace(&ns);
    // The token names the attempt, but losing a permission must also stop its holder.
    caller
        .check_publish(&ns, ACTIONS_RESOURCE)
        .map_err(|e| auth_error_response(&e))?;
    let done = ledger.finish(&ns, &id, &body.token, body.happened, body.result);
    answer(done.await).map(Json)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolveBody {
    happened: bool,
    #[serde(default)]
    result: Value,
}

async fn resolve(
    Extension(caller): Extension<Caller>,
    State(ledger): Ledger,
    Path((ns, id)): Path<(String, String)>,
    Json(body): Json<ResolveBody>,
) -> Result<Json<ActionRecord>, Response> {
    let ns = normalize_namespace(&ns);
    may_write(&caller, &ns, RESOLVED_EVENT).await?;
    let resolver = caller.principal().subject;
    let done = ledger.resolve(&ns, &id, &resolver, body.happened, body.result);
    answer(done.await).map(Json)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VoteBody {
    approve: bool,
    #[serde(default)]
    reason: String,
}

async fn vote(
    Extension(caller): Extension<Caller>,
    State(ledger): Ledger,
    Path((ns, id)): Path<(String, String)>,
    Json(body): Json<VoteBody>,
) -> Result<Json<ActionRecord>, Response> {
    let ns = normalize_namespace(&ns);
    may_write(&caller, &ns, VOTE_EVENT).await?;
    let voter = caller.principal().subject;
    let done = ledger.vote(&ns, &id, &voter, body.approve, &body.reason);
    answer(done.await).map(Json)
}

async fn read(
    Extension(caller): Extension<Caller>,
    State(ledger): Ledger,
    Path((ns, id)): Path<(String, String)>,
) -> Result<Json<ActionRecord>, Response> {
    let ns = normalize_namespace(&ns);
    may_read(&caller, &ns).await?;
    run(move || ledger.get(&ns, &id)).await.map(Json)
}

#[derive(Deserialize)]
struct ListQuery {
    status: Option<ActionStatus>,
    #[serde(default)]
    after: String,
    limit: Option<usize>,
}

async fn list(
    Extension(caller): Extension<Caller>,
    State(ledger): Ledger,
    Path(ns): Path<String>,
    Query(query): Query<ListQuery>,
) -> Result<Json<Vec<ActionRecord>>, Response> {
    let ns = normalize_namespace(&ns);
    may_read(&caller, &ns).await?;
    let limit = query.limit.unwrap_or(100).clamp(1, 1000);
    run(move || ledger.list(&ns, query.status, &query.after, limit))
        .await
        .map(Json)
}
