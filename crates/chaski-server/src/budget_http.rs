//! Admin REST API for Event-Driven Two-Phase Budget Reservation & Settlement (`#97`).
//!
//! - `GET /admin/v1/budgets` — List all budget accounts
//! - `POST /admin/v1/budgets` — Create or update a budget account
//! - `GET /admin/v1/budgets/{id}` — Inspect budget spend & active reservations
//! - `POST /admin/v1/budgets/{id}/reserve` — Reserve estimated USD/tokens (`402` if exceeded)
//! - `POST /admin/v1/budgets/{id}/settle` — Settle a reservation with actual usage
//! - `POST /admin/v1/budgets/{id}/release` — Release an unused reservation

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_agents::{
    AgentError, BudgetGuard, BudgetReservation, BudgetSnapshot, CreateBudgetRequest,
    ReserveBudgetRequest, SettleBudgetRequest,
};
use serde::Deserialize;

#[derive(Clone)]
struct BudgetState {
    guard: Arc<BudgetGuard>,
}

/// Builds the two-phase budget reservation & settlement router.
pub fn build_budget_router(guard: Arc<BudgetGuard>) -> Router {
    let state = BudgetState { guard };
    Router::new()
        .route("/admin/v1/budgets", get(list_budgets).post(upsert_budget))
        .route("/admin/v1/budgets/{id}", get(get_budget))
        .route("/admin/v1/budgets/{id}/reserve", post(reserve_budget))
        .route("/admin/v1/budgets/{id}/settle", post(settle_budget))
        .route("/admin/v1/budgets/{id}/release", post(release_budget))
        .with_state(state)
}

async fn list_budgets(State(state): State<BudgetState>) -> impl IntoResponse {
    let budgets = state.guard.list_budgets();
    (
        StatusCode::OK,
        Json(serde_json::json!({ "budgets": budgets })),
    )
}

async fn upsert_budget(
    State(state): State<BudgetState>,
    Json(req): Json<CreateBudgetRequest>,
) -> Result<(StatusCode, Json<BudgetSnapshot>), Response> {
    let created = state.guard.upsert_budget(req).await;
    created
        .map(|snap| (StatusCode::CREATED, Json(snap)))
        .map_err(agent_err_to_http)
}

async fn get_budget(
    State(state): State<BudgetState>,
    Path(id): Path<String>,
) -> Result<Json<BudgetSnapshot>, Response> {
    state.guard.get_budget(&id).map(Json).ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("budget not found: {id}") })),
        )
            .into_response()
    })
}

async fn reserve_budget(
    State(state): State<BudgetState>,
    Path(id): Path<String>,
    Json(req): Json<ReserveBudgetRequest>,
) -> Result<(StatusCode, Json<BudgetReservation>), Response> {
    state
        .guard
        .reserve(&id, req)
        .await
        .map(|r| (StatusCode::CREATED, Json(r)))
        .map_err(agent_err_to_http)
}

async fn settle_budget(
    State(state): State<BudgetState>,
    Path(id): Path<String>,
    Json(req): Json<SettleBudgetRequest>,
) -> Result<Json<BudgetSnapshot>, Response> {
    state
        .guard
        .settle(&id, req)
        .await
        .map(Json)
        .map_err(agent_err_to_http)
}

#[derive(Debug, Deserialize)]
struct ReleaseBody {
    reservation_id: String,
}

async fn release_budget(
    State(state): State<BudgetState>,
    Path(id): Path<String>,
    Json(body): Json<ReleaseBody>,
) -> Result<Json<BudgetSnapshot>, Response> {
    state
        .guard
        .release(&id, &body.reservation_id)
        .await
        .map(Json)
        .map_err(agent_err_to_http)
}

fn agent_err_to_http(e: AgentError) -> Response {
    let status = match e {
        AgentError::Broker(err) => return crate::http::HttpError(err).into_response(),
        AgentError::BudgetNotFound(_) | AgentError::ReservationNotFound(_) => StatusCode::NOT_FOUND,
        AgentError::BudgetExceeded(_) => StatusCode::PAYMENT_REQUIRED,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(serde_json::json!({ "error": e.to_string() }))).into_response()
}
