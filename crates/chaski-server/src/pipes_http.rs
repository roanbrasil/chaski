//! Admin REST API for Declarative Event Pipes (`/admin/v1/pipes`).

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{delete, get};
use axum::{Json, Router};
use chaski_core::{CreatePipeRequest, EventPipeEngine};
use serde::Deserialize;
use serde_json::json;

#[derive(Clone)]
struct PipesState {
    pipes: Arc<EventPipeEngine>,
}

/// Builds the `/admin/v1/pipes` REST router.
pub fn build_pipes_router(pipes: Arc<EventPipeEngine>) -> Router {
    let state = PipesState { pipes };
    Router::new()
        .route("/admin/v1/pipes", get(list_pipes).post(create_pipe))
        .route("/admin/v1/pipes/{id}", delete(delete_pipe))
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct ListPipesQuery {
    #[serde(default)]
    namespace: Option<String>,
}

async fn list_pipes(
    State(state): State<PipesState>,
    Query(q): Query<ListPipesQuery>,
) -> impl IntoResponse {
    let ns = q.namespace.as_deref().filter(|s| !s.is_empty());
    let pipes = state.pipes.list(ns).await;
    (StatusCode::OK, Json(json!({ "pipes": pipes })))
}

async fn create_pipe(
    State(state): State<PipesState>,
    Json(req): Json<CreatePipeRequest>,
) -> impl IntoResponse {
    match state.pipes.create(req).await {
        Ok(rule) => (StatusCode::CREATED, Json(json!(rule))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

async fn delete_pipe(State(state): State<PipesState>, Path(id): Path<String>) -> impl IntoResponse {
    match state.pipes.delete(&id).await {
        Ok(true) => (StatusCode::OK, Json(json!({ "deleted": true, "id": id }))),
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("pipe '{id}' not found") })),
        ),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}
