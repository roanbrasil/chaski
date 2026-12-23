//! HTTP endpoints for Semantic Idempotency & Event Deduplication (`/v1/events/idempotency/*`).

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_agents::{SemanticEventCandidate, SemanticIdempotencyEngine};
use serde::Deserialize;

#[derive(Clone)]
struct SemanticIdempotencyState {
    engine: Arc<SemanticIdempotencyEngine>,
}

/// Builds the `/v1/events/idempotency/*` router.
pub fn build_semantic_idempotency_router(engine: Arc<SemanticIdempotencyEngine>) -> Router {
    let state = SemanticIdempotencyState { engine };

    Router::new()
        .route("/v1/events/idempotency/evaluate", post(evaluate_event))
        .route("/v1/events/idempotency/records", get(list_records))
        .route("/v1/events/idempotency/stats", get(get_stats))
        .with_state(state)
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
