//! HTTP endpoints for Minimum Sufficient Context Selection (`/v1/context/select`,
//! `/v1/context/selector/stats`).

use std::sync::Arc;

use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_agents::{ContextSelectionRequest, MinimumContextSelector};

#[derive(Clone)]
struct ContextSelectorState {
    selector: Arc<MinimumContextSelector>,
}

/// Builds the `/v1/context/select` & `/v1/context/selector/stats` router.
pub fn build_context_selector_router() -> Router {
    let state = ContextSelectorState {
        selector: Arc::new(MinimumContextSelector::new()),
    };

    Router::new()
        .route("/v1/context/select", post(select_context))
        .route("/v1/context/selector/stats", get(get_stats))
        .with_state(state)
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
