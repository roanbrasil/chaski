//! HTTP endpoints for Semantic Contract Drift Detection (`/v1/schemas/drift/*`).

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_auth::SecurityManager;
use chaski_schema::{SemanticContract, SemanticDriftDetector};
use serde::Deserialize;

#[derive(Clone)]
struct SemanticDriftState {
    detector: Arc<SemanticDriftDetector>,
    security: Arc<SecurityManager>,
}

/// Builds the `/v1/schemas/drift/*` router gated by [`SecurityManager`] when enforce mode is enabled.
pub fn build_semantic_drift_router(security: Arc<SecurityManager>) -> Router {
    let state = SemanticDriftState {
        detector: Arc::new(SemanticDriftDetector::default()),
        security,
    };

    Router::new()
        .route("/v1/schemas/drift/contracts", post(register_contract))
        .route(
            "/v1/schemas/drift/contracts/{subject}",
            get(list_subject_contracts),
        )
        .route("/v1/schemas/drift/observe", post(observe_event))
        .route("/v1/schemas/drift/stats", get(get_stats))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_auth_when_enforcing,
        ))
        .with_state(state)
}

async fn require_auth_when_enforcing(
    State(state): State<SemanticDriftState>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if !state.security.is_enforcing() {
        return next.run(req).await;
    }
    let auth_hdr = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok());
    let mtls_hdr = req
        .headers()
        .get("x-client-cert-subject")
        .and_then(|v| v.to_str().ok());
    match state.security.authenticate(auth_hdr, mtls_hdr).await {
        Ok(principal) if principal.auth_method != "anonymous" => next.run(req).await,
        Ok(_) => (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({
                "error": "authentication required for semantic drift endpoints",
                "code": "unauthorized"
            })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({
                "error": err.to_string(),
                "code": "unauthorized"
            })),
        )
            .into_response(),
    }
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
