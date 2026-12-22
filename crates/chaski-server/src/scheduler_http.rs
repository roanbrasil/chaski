//! Admin REST API for recurring event schedules and cron workflow timers (`/admin/v1/schedules`).

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_core::{CreateScheduleRequest, EventScheduler};
use serde::Deserialize;

#[derive(Clone)]
struct SchedulerState {
    scheduler: Arc<EventScheduler>,
}

/// Builds the `/admin/v1/schedules` router.
pub fn build_scheduler_router(scheduler: Arc<EventScheduler>) -> Router {
    let state = SchedulerState { scheduler };
    Router::new()
        .route(
            "/admin/v1/schedules",
            get(list_schedules).post(create_schedule),
        )
        .route(
            "/admin/v1/schedules/{id}",
            get(get_schedule).delete(delete_schedule),
        )
        .route("/admin/v1/schedules/{id}/pause", post(pause_schedule))
        .route("/admin/v1/schedules/{id}/resume", post(resume_schedule))
        .route("/admin/v1/schedules/{id}/trigger", post(trigger_schedule))
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    #[serde(default)]
    namespace: Option<String>,
}

async fn list_schedules(
    State(state): State<SchedulerState>,
    Query(q): Query<ListQuery>,
) -> impl IntoResponse {
    let ns = q.namespace.as_deref().filter(|s| !s.is_empty());
    let schedules = state.scheduler.list(ns).await;
    (
        StatusCode::OK,
        Json(serde_json::json!({ "schedules": schedules })),
    )
}

async fn create_schedule(
    State(state): State<SchedulerState>,
    Json(req): Json<CreateScheduleRequest>,
) -> impl IntoResponse {
    match state.scheduler.create(req).await {
        Ok(rec) => (StatusCode::CREATED, Json(serde_json::json!(rec))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn get_schedule(
    State(state): State<SchedulerState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.scheduler.get(&id).await {
        Some(rec) => (StatusCode::OK, Json(serde_json::json!(rec))),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("schedule '{id}' not found") })),
        ),
    }
}

async fn pause_schedule(
    State(state): State<SchedulerState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.scheduler.pause(&id).await {
        Ok(rec) => (StatusCode::OK, Json(serde_json::json!(rec))),
        Err(e) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn resume_schedule(
    State(state): State<SchedulerState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.scheduler.resume(&id).await {
        Ok(rec) => (StatusCode::OK, Json(serde_json::json!(rec))),
        Err(e) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn trigger_schedule(
    State(state): State<SchedulerState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.scheduler.trigger_now(&id).await {
        Ok(res) => (StatusCode::OK, Json(serde_json::json!(res))),
        Err(e) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn delete_schedule(
    State(state): State<SchedulerState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.scheduler.delete(&id).await {
        Ok(true) => (
            StatusCode::OK,
            Json(serde_json::json!({ "deleted": true, "id": id })),
        ),
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("schedule '{id}' not found") })),
        ),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}
