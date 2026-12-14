//! Admin REST API for the Event-Sourced Saga Orchestrator (`/admin/v1/sagas/*`).

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_agents::{SagaOrchestrator, StartSagaRequest};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Clone)]
struct SagaState {
    sagas: Arc<SagaOrchestrator>,
}

/// Builds the `/admin/v1/sagas/*` REST router.
pub fn build_saga_router(sagas: Arc<SagaOrchestrator>) -> Router {
    let state = SagaState { sagas };
    Router::new()
        .route("/admin/v1/sagas", get(list_sagas).post(start_saga))
        .route("/admin/v1/sagas/{id}", get(get_saga))
        .route(
            "/admin/v1/sagas/{id}/step/{step}/complete",
            post(complete_step),
        )
        .route("/admin/v1/sagas/{id}/step/{step}/fail", post(fail_step))
        .route(
            "/admin/v1/sagas/{id}/compensate/{step}/complete",
            post(complete_compensation),
        )
        .route(
            "/admin/v1/sagas/{id}/compensate/{step}/fail",
            post(fail_compensation),
        )
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    #[serde(default)]
    namespace: Option<String>,
}

async fn list_sagas(
    State(state): State<SagaState>,
    Query(q): Query<ListQuery>,
) -> impl IntoResponse {
    let ns = q.namespace.as_deref().filter(|s| !s.is_empty());
    let sagas = state.sagas.list(ns).await;
    (StatusCode::OK, Json(json!({ "sagas": sagas })))
}

async fn start_saga(
    State(state): State<SagaState>,
    Json(req): Json<StartSagaRequest>,
) -> impl IntoResponse {
    match state.sagas.start(req).await {
        Ok(rec) => (StatusCode::CREATED, Json(json!(rec))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

async fn get_saga(State(state): State<SagaState>, Path(id): Path<String>) -> impl IntoResponse {
    match state.sagas.get(&id).await {
        Some(rec) => (StatusCode::OK, Json(json!(rec))),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("saga '{id}' not found") })),
        ),
    }
}

#[derive(Debug, Deserialize)]
struct StepOutputBody {
    #[serde(default)]
    output: Value,
}

async fn complete_step(
    State(state): State<SagaState>,
    Path((id, step)): Path<(String, String)>,
    body: Option<Json<StepOutputBody>>,
) -> impl IntoResponse {
    let output = body.map_or(Value::Null, |Json(b)| b.output);
    match state.sagas.complete_step(&id, &step, output).await {
        Ok(rec) => (StatusCode::OK, Json(json!(rec))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

#[derive(Debug, Deserialize)]
struct FailBody {
    #[serde(default = "default_reason")]
    reason: String,
}

fn default_reason() -> String {
    "step failed".to_owned()
}

async fn fail_step(
    State(state): State<SagaState>,
    Path((id, step)): Path<(String, String)>,
    body: Option<Json<FailBody>>,
) -> impl IntoResponse {
    let reason = body.map_or_else(default_reason, |Json(b)| b.reason);
    match state.sagas.fail_step(&id, &step, reason).await {
        Ok(rec) => (StatusCode::OK, Json(json!(rec))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

async fn complete_compensation(
    State(state): State<SagaState>,
    Path((id, step)): Path<(String, String)>,
) -> impl IntoResponse {
    match state.sagas.complete_compensation(&id, &step).await {
        Ok(rec) => (StatusCode::OK, Json(json!(rec))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

async fn fail_compensation(
    State(state): State<SagaState>,
    Path((id, step)): Path<(String, String)>,
    body: Option<Json<FailBody>>,
) -> impl IntoResponse {
    let reason = body.map_or_else(default_reason, |Json(b)| b.reason);
    match state.sagas.fail_compensation(&id, &step, reason).await {
        Ok(rec) => (StatusCode::OK, Json(json!(rec))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}
