//! Admin REST API for Scatter-Gather / Fan-In Barrier Coordinator (`/admin/v1/gathers`).

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_agents::{CreateGatherRequest, GatherCoordinator};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Clone)]
struct GatherState {
    gathers: Arc<GatherCoordinator>,
}

/// Builds the `/admin/v1/gathers` REST router.
pub fn build_gather_router(gathers: Arc<GatherCoordinator>) -> Router {
    let state = GatherState { gathers };
    Router::new()
        .route("/admin/v1/gathers", get(list_gathers).post(create_gather))
        .route("/admin/v1/gathers/{id}", get(get_gather))
        .route(
            "/admin/v1/gathers/{id}/contribute",
            post(contribute_to_gather),
        )
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    #[serde(default)]
    namespace: Option<String>,
}

async fn list_gathers(
    State(state): State<GatherState>,
    Query(q): Query<ListQuery>,
) -> impl IntoResponse {
    let ns = q.namespace.as_deref().filter(|s| !s.is_empty());
    let gathers = state.gathers.list(ns).await;
    (StatusCode::OK, Json(json!({ "gathers": gathers })))
}

async fn create_gather(
    State(state): State<GatherState>,
    Json(req): Json<CreateGatherRequest>,
) -> impl IntoResponse {
    match state.gathers.create(req).await {
        Ok(b) => (StatusCode::CREATED, Json(json!(b))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

async fn get_gather(State(state): State<GatherState>, Path(id): Path<String>) -> impl IntoResponse {
    match state.gathers.get(&id).await {
        Some(b) => (StatusCode::OK, Json(json!(b))),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("gather '{id}' not found") })),
        ),
    }
}

#[derive(Debug, Deserialize)]
struct ContributeBody {
    source: String,
    #[serde(default)]
    payload: Value,
}

async fn contribute_to_gather(
    State(state): State<GatherState>,
    Path(id): Path<String>,
    Json(body): Json<ContributeBody>,
) -> impl IntoResponse {
    match state
        .gathers
        .contribute(&id, body.source, body.payload)
        .await
    {
        Ok(b) => (StatusCode::OK, Json(json!(b))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}
