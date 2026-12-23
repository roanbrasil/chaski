//! HTTP endpoints for Semantic Contract Drift Detection (`/v1/schemas/drift/*`).

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_schema::{SemanticContract, SemanticDriftDetector};
use serde::Deserialize;

#[derive(Clone)]
struct SemanticDriftState {
    detector: Arc<SemanticDriftDetector>,
}

/// Builds the `/v1/schemas/drift/*` router.
pub fn build_semantic_drift_router(detector: Arc<SemanticDriftDetector>) -> Router {
    let state = SemanticDriftState { detector };

    Router::new()
        .route("/v1/schemas/drift/contracts", post(register_contract))
        .route(
            "/v1/schemas/drift/contracts/{subject}",
            get(list_subject_contracts),
        )
        .route("/v1/schemas/drift/observe", post(observe_event))
        .route("/v1/schemas/drift/stats", get(get_stats))
        .with_state(state)
}

async fn register_contract(
    State(state): State<SemanticDriftState>,
    Json(contract): Json<SemanticContract>,
) -> impl IntoResponse {
    let subject = contract.subject.clone();
    let version = contract.version;
    let drift_report = state.detector.register_contract(contract);
    (
        StatusCode::CREATED,
        Json(serde_json::json!({
            "subject": subject,
            "version": version,
            "drift_report": drift_report,
        })),
    )
}

async fn list_subject_contracts(
    State(state): State<SemanticDriftState>,
    Path(subject): Path<String>,
) -> impl IntoResponse {
    Json(state.detector.list_contracts(&subject))
}

#[derive(Debug, Deserialize)]
struct ObserveRequest {
    subject: String,
    payload: serde_json::Value,
}

async fn observe_event(
    State(state): State<SemanticDriftState>,
    Json(req): Json<ObserveRequest>,
) -> impl IntoResponse {
    Json(state.detector.observe_event(&req.subject, &req.payload))
}

async fn get_stats(State(state): State<SemanticDriftState>) -> impl IntoResponse {
    Json(state.detector.stats())
}
