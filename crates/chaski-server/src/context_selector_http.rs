//! HTTP endpoints for Minimum Sufficient Context Selection (`/v1/context/select`,
//! `/v1/context/selector/stats`).

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_agents::{ContextSelectionRequest, MinimumContextSelector};
use chaski_auth::SecurityManager;

#[derive(Clone)]
struct ContextSelectorState {
    selector: Arc<MinimumContextSelector>,
    security: Arc<SecurityManager>,
}

/// Builds the `/v1/context/select` & `/v1/context/selector/stats` router gated by
/// [`SecurityManager`] when enforce mode is enabled.
pub fn build_context_selector_router(security: Arc<SecurityManager>) -> Router {
    let state = ContextSelectorState {
        selector: Arc::new(MinimumContextSelector::new()),
        security,
    };

    Router::new()
        .route("/v1/context/select", post(select_context))
        .route("/v1/context/selector/stats", get(get_stats))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_auth_when_enforcing,
        ))
        .with_state(state)
}

async fn require_auth_when_enforcing(
    State(state): State<ContextSelectorState>,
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
                "error": "authentication required for context selector endpoints",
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

async fn select_context(
    State(state): State<ContextSelectorState>,
    Json(req): Json<ContextSelectionRequest>,
) -> impl IntoResponse {
    Json(state.selector.select(&req))
}

async fn get_stats(State(state): State<ContextSelectorState>) -> impl IntoResponse {
    Json(state.selector.stats())
}
