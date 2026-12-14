//! Admin REST API for Event Coalescing, Debouncing & Windowed Micro-Batching
//! (`/admin/v1/windows`).

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chaski_core::{CoalescingWindowEngine, CreateWindowRequest};
use serde::Deserialize;
use serde_json::json;

#[derive(Clone)]
struct WindowsState {
    windows: Arc<CoalescingWindowEngine>,
}

/// Builds the `/admin/v1/windows` REST router.
pub fn build_windows_router(windows: Arc<CoalescingWindowEngine>) -> Router {
    let state = WindowsState { windows };
    Router::new()
        .route("/admin/v1/windows", get(list_windows).post(create_window))
        .route("/admin/v1/windows/{id}", delete(delete_window))
        .route("/admin/v1/windows/{id}/flush", post(flush_window))
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    #[serde(default)]
    namespace: Option<String>,
}

async fn list_windows(
    State(state): State<WindowsState>,
    Query(q): Query<ListQuery>,
) -> impl IntoResponse {
    let ns = q.namespace.as_deref().filter(|s| !s.is_empty());
    let windows = state.windows.list(ns).await;
    (StatusCode::OK, Json(json!({ "windows": windows })))
}

async fn create_window(
    State(state): State<WindowsState>,
    Json(req): Json<CreateWindowRequest>,
) -> impl IntoResponse {
    match state.windows.create(req).await {
        Ok(rule) => (StatusCode::CREATED, Json(json!(rule))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

async fn flush_window(
    State(state): State<WindowsState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.windows.flush_window(&id).await {
        Ok(batches) => (
            StatusCode::OK,
            Json(json!({ "flushed": batches.len(), "batches": batches })),
        ),
        Err(e) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

async fn delete_window(
    State(state): State<WindowsState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    if state.windows.delete(&id).await {
        (StatusCode::OK, Json(json!({ "deleted": true, "id": id })))
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("window '{id}' not found") })),
        )
    }
}
