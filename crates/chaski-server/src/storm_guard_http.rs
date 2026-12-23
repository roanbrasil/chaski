//! HTTP endpoints for Event Storm Prevention & Causal Cycle Detection
//! (`/v1/events/storm/check`, `/v1/events/storm/stats`).

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_agents::{CausalEventStep, EventStormGuard, StormVerdict};
use chaski_auth::SecurityManager;

#[derive(Clone)]
struct StormGuardState {
    guard: Arc<EventStormGuard>,
    security: Arc<SecurityManager>,
}

/// Builds the `/v1/events/storm/*` router gated by [`SecurityManager`] when enforce mode is on.
pub fn build_storm_guard_router(security: Arc<SecurityManager>) -> Router {
    let state = StormGuardState {
        guard: Arc::new(EventStormGuard::default()),
        security,
    };

    Router::new()
        .route("/v1/events/storm/check", post(check_step))
        .route("/v1/events/storm/stats", get(get_stats))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_auth_when_enforcing,
        ))
        .with_state(state)
}

async fn require_auth_when_enforcing(
    State(state): State<StormGuardState>,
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
                "error": "authentication required for event storm guard endpoints",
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

async fn check_step(
    State(state): State<StormGuardState>,
    Json(step): Json<CausalEventStep>,
) -> impl IntoResponse {
    let verdict = state.guard.check_and_record(&step);
    let status = match verdict {
        StormVerdict::Allowed { .. } => StatusCode::OK,
        StormVerdict::Quarantined { .. } => StatusCode::CONFLICT,
    };
    (status, Json(verdict))
}

async fn get_stats(State(state): State<StormGuardState>) -> impl IntoResponse {
    Json(state.guard.stats())
}
