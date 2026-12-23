//! HTTP endpoints for Event-Driven Semantic Cache Invalidation & Evidence-Audited Decision Replay
//! (`/v1/ai/cache/*`).

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_auth::SecurityManager;
use chaski_gateway_ai::{
    EventDrivenSemanticCache, GroundedCacheEntry, KnowledgeChangeEvent, LookupOptions,
};
use serde::Deserialize;

#[derive(Clone)]
struct SemanticCacheState {
    cache: Arc<EventDrivenSemanticCache>,
    security: Arc<SecurityManager>,
}

/// Builds the `/v1/ai/cache/*` router gated by [`SecurityManager`] when enforce mode is enabled.
pub fn build_semantic_cache_router(
    cache: Arc<EventDrivenSemanticCache>,
    security: Arc<SecurityManager>,
) -> Router {
    let state = SemanticCacheState { cache, security };

    Router::new()
        .route("/v1/ai/cache/entries", post(insert_entry))
        .route("/v1/ai/cache/lookup", post(lookup_entry))
        .route("/v1/ai/cache/events", post(on_knowledge_event))
        .route("/v1/ai/cache/feedback", post(report_feedback))
        .route("/v1/ai/cache/stats", get(get_stats))
        .route("/v1/ai/cache/decisions", get(get_decisions))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_auth_when_enforcing,
        ))
        .with_state(state)
}

async fn require_auth_when_enforcing(
    State(state): State<SemanticCacheState>,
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
                "error": "authentication required for semantic cache endpoints",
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

#[derive(Debug, Deserialize)]
struct InsertEntryRequest {
    /// Optional raw query text; used to compute `query_sha256` if `entry.query_sha256` is empty.
    #[serde(default)]
    query: Option<String>,
    /// Grounded cache entry payload.
    #[serde(flatten)]
    entry: GroundedCacheEntry,
}

async fn insert_entry(
    State(state): State<SemanticCacheState>,
    Json(req): Json<InsertEntryRequest>,
) -> impl IntoResponse {
    let mut entry = req.entry;
    if entry.query_sha256.is_empty()
        && let Some(q) = req.query.as_deref()
    {
        entry.query_sha256 = EventDrivenSemanticCache::hash_query(q);
    }
    let entry_id = entry.entry_id.clone();
    let query_sha256 = entry.query_sha256.clone();
    state.cache.insert(entry).await;
    (
        StatusCode::CREATED,
        Json(serde_json::json!({
            "entry_id": entry_id,
            "query_sha256": query_sha256,
            "status": "cached"
        })),
    )
}

#[derive(Debug, Deserialize)]
struct LookupRequest {
    #[serde(default = "default_namespace")]
    namespace: String,
    query: String,
    query_embedding: Vec<f32>,
    #[serde(flatten)]
    options: LookupOptions,
}

fn default_namespace() -> String {
    "default".to_owned()
}

async fn lookup_entry(
    State(state): State<SemanticCacheState>,
    Json(req): Json<LookupRequest>,
) -> impl IntoResponse {
    match state
        .cache
        .lookup_with_options(
            &req.namespace,
            &req.query,
            &req.query_embedding,
            &req.options,
        )
        .await
    {
        Some((entry, similarity)) => Json(serde_json::json!({
            "hit": true,
            "similarity": similarity,
            "entry": entry,
        })),
        None => Json(serde_json::json!({
            "hit": false,
            "similarity": serde_json::Value::Null,
            "entry": serde_json::Value::Null,
        })),
    }
}

#[derive(Debug, Deserialize)]
struct FeedbackRequest {
    hit_was_correct: bool,
}

async fn report_feedback(
    State(state): State<SemanticCacheState>,
    Json(req): Json<FeedbackRequest>,
) -> impl IntoResponse {
    let threshold = state.cache.report_feedback(req.hit_was_correct).await;
    Json(serde_json::json!({
        "current_similarity_threshold": threshold,
    }))
}

async fn on_knowledge_event(
    State(state): State<SemanticCacheState>,
    Json(event): Json<KnowledgeChangeEvent>,
) -> impl IntoResponse {
    let report = state.cache.on_knowledge_event(&event).await;
    Json(report)
}

async fn get_stats(State(state): State<SemanticCacheState>) -> impl IntoResponse {
    Json(state.cache.stats().await)
}

async fn get_decisions(State(state): State<SemanticCacheState>) -> impl IntoResponse {
    Json(state.cache.decision_audit_log().await)
}
