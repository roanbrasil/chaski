//! Enterprise Integration Patterns REST API (`#161`, `#162`):
//! - `GET/POST /admin/v1/wiretaps`, `DELETE /admin/v1/wiretaps/{id}`
//! - `GET/POST /admin/v1/splitters`, `DELETE /admin/v1/splitters/{id}`
//! - `POST /v1/priority/{channel}/enqueue`, `POST /v1/priority/{channel}/dequeue`, `GET /v1/priority/{channel}/stats`

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chaski_core::{
    CreateSplitterRequest, CreateWireTapRequest, MessageSplitterEngine, PriorityEnqueueRequest,
    PriorityQueueEngine, WireTapEngine,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::http::HttpError;

#[derive(Clone)]
struct EipState {
    wiretaps: Arc<WireTapEngine>,
    splitters: Arc<MessageSplitterEngine>,
    priority: Arc<PriorityQueueEngine>,
}

/// Builds the Wire Tap, Message Splitter, and Priority Channel Axum router.
pub fn build_eip_router(
    wiretaps: Arc<WireTapEngine>,
    splitters: Arc<MessageSplitterEngine>,
    priority: Arc<PriorityQueueEngine>,
) -> Router {
    let state = EipState {
        wiretaps,
        splitters,
        priority,
    };

    Router::new()
        .route(
            "/admin/v1/wiretaps",
            get(list_wiretaps).post(create_wiretap),
        )
        .route("/admin/v1/wiretaps/{id}", delete(delete_wiretap))
        .route(
            "/admin/v1/splitters",
            get(list_splitters).post(create_splitter),
        )
        .route("/admin/v1/splitters/{id}", delete(delete_splitter))
        .route("/v1/priority/{channel}/enqueue", post(priority_enqueue))
        .route("/v1/priority/{channel}/dequeue", post(priority_dequeue))
        .route("/v1/priority/{channel}/stats", get(priority_stats))
        .with_state(state)
}

async fn list_wiretaps(State(state): State<EipState>) -> Json<Value> {
    let rules = state.wiretaps.list();
    Json(json!({ "wiretaps": rules }))
}

async fn create_wiretap(
    State(state): State<EipState>,
    Json(req): Json<CreateWireTapRequest>,
) -> Result<(StatusCode, Json<Value>), Response> {
    state
        .wiretaps
        .create(req)
        .await
        .map(|r| {
            (
                StatusCode::CREATED,
                Json(serde_json::to_value(r).unwrap_or_default()),
            )
        })
        .map_err(|err| HttpError(err).into_response())
}

async fn delete_wiretap(
    State(state): State<EipState>,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Value>), HttpError> {
    let deleted = state.wiretaps.delete(&id).await.map_err(HttpError)?;
    let status = if deleted {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    Ok((status, Json(json!({ "deleted": deleted }))))
}

async fn list_splitters(State(state): State<EipState>) -> Json<Value> {
    let rules = state.splitters.list();
    Json(json!({ "splitters": rules }))
}

async fn create_splitter(
    State(state): State<EipState>,
    Json(req): Json<CreateSplitterRequest>,
) -> Result<(StatusCode, Json<Value>), Response> {
    state
        .splitters
        .create(req)
        .await
        .map(|r| {
            (
                StatusCode::CREATED,
                Json(serde_json::to_value(r).unwrap_or_default()),
            )
        })
        .map_err(|err| HttpError(err).into_response())
}

async fn delete_splitter(
    State(state): State<EipState>,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Value>), HttpError> {
    let deleted = state.splitters.delete(&id).await.map_err(HttpError)?;
    let status = if deleted {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    Ok((status, Json(json!({ "deleted": deleted }))))
}

async fn priority_enqueue(
    State(state): State<EipState>,
    Path(channel): Path<String>,
    Json(req): Json<PriorityEnqueueRequest>,
) -> (StatusCode, Json<Value>) {
    let item = state.priority.enqueue(&channel, req).await;
    (
        StatusCode::CREATED,
        Json(serde_json::to_value(item).unwrap_or_default()),
    )
}

#[derive(Debug, Default, Deserialize)]
struct DequeueBody {
    #[serde(default)]
    namespace: String,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    now_override_ns: Option<i64>,
}

const fn default_limit() -> usize {
    1
}

async fn priority_dequeue(
    State(state): State<EipState>,
    Path(channel): Path<String>,
    Json(body): Json<DequeueBody>,
) -> Json<Value> {
    let items = state
        .priority
        .dequeue(&body.namespace, &channel, body.limit, body.now_override_ns)
        .await;
    Json(json!({ "items": items }))
}

#[derive(Debug, Default, Deserialize)]
struct NsQuery {
    #[serde(default)]
    namespace: String,
}

async fn priority_stats(
    State(state): State<EipState>,
    Path(channel): Path<String>,
    Query(q): Query<NsQuery>,
) -> Json<Value> {
    let summary = state.priority.stats(&q.namespace, &channel).await;
    Json(serde_json::to_value(summary).unwrap_or_default())
}
