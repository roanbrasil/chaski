//! HTTP endpoints for Semantic Idempotency & Event Deduplication (`/v1/events/idempotency/*`).

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_agents::{SemanticEventCandidate, SemanticIdempotencyEngine};
use chaski_auth::SecurityManager;
use serde::Deserialize;

#[derive(Clone)]
struct SemanticIdempotencyState {
    engine: Arc<SemanticIdempotencyEngine>,
    security: Arc<SecurityManager>,
}

/// Builds the `/v1/events/idempotency/*` router gated by [`SecurityManager`] when enforce mode is on.
pub fn build_semantic_idempotency_router(security: Arc<SecurityManager>) -> Router {
    let state = SemanticIdempotencyState {
        engine: Arc::new(SemanticIdempotencyEngine::default()),
        security,
    };

    Router::new()
        .route("/v1/events/idempotency/evaluate", post(evaluate_event))
        .route("/v1/events/idempotency/records", get(list_records))
        .route("/v1/events/idempotency/stats", get(get_stats))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_auth_when_enforcing,
        ))
        .with_state(state)
}

async fn require_auth_when_enforcing(
    State(state): State<SemanticIdempotencyState>,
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
                "error": "authentication required for semantic idempotency endpoints",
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

async fn evaluate_event(
    State(state): State<SemanticIdempotencyState>,
    Json(candidate): Json<SemanticEventCandidate>,
) -> impl IntoResponse {
    Json(state.engine.evaluate(candidate))
}

#[derive(Debug, Deserialize)]
struct NamespaceQuery {
    #[serde(default = "default_namespace")]
    namespace: String,
}

fn default_namespace() -> String {
    "default".to_owned()
}

async fn list_records(
    State(state): State<SemanticIdempotencyState>,
    Query(q): Query<NamespaceQuery>,
) -> impl IntoResponse {
    Json(state.engine.records(&q.namespace))
}

async fn get_stats(State(state): State<SemanticIdempotencyState>) -> impl IntoResponse {
    Json(state.engine.stats())
}
