//! HTTP endpoints for Event Storm Prevention & Causal Cycle Detection
//! (`/v1/events/storm/check`, `/v1/events/storm/stats`).

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_agents::{CausalEventStep, EventStormGuard, StormVerdict};

#[derive(Clone)]
struct StormGuardState {
    guard: Arc<EventStormGuard>,
}

/// Builds the `/v1/events/storm/*` router.
pub fn build_storm_guard_router(guard: Arc<EventStormGuard>) -> Router {
    let state = StormGuardState { guard };

    Router::new()
        .route("/v1/events/storm/check", post(check_step))
        .route("/v1/events/storm/stats", get(get_stats))
        .with_state(state)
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
