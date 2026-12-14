//! Admin REST API for Schema-Guided Self-Correction / Reflection Loop policies.
//!
//! - `GET /admin/v1/reflection/policies` — List all configured reflection policies
//! - `POST /admin/v1/reflection/policies` — Create or update a reflection policy
//! - `DELETE /admin/v1/reflection/policies/{ns}/{stream}` — Remove a reflection policy

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get};
use axum::{Json, Router};
use chaski_core::{BrokerError, ReflectionGuard, ReflectionPolicy};

#[derive(Clone)]
struct ReflectionState {
    guard: Arc<ReflectionGuard>,
}

/// Builds the reflection policy management router.
pub fn build_reflection_router(guard: Arc<ReflectionGuard>) -> Router {
    let state = ReflectionState { guard };
    Router::new()
        .route(
            "/admin/v1/reflection/policies",
            get(list_policies).post(register_policy),
        )
        .route(
            "/admin/v1/reflection/policies/{ns}/{stream}",
            delete(delete_policy),
        )
        .with_state(state)
}

async fn list_policies(State(state): State<ReflectionState>) -> impl IntoResponse {
    let policies = state.guard.list_policies().await;
    (
        StatusCode::OK,
        Json(serde_json::json!({ "policies": policies })),
    )
}

async fn register_policy(
    State(state): State<ReflectionState>,
    Json(policy): Json<ReflectionPolicy>,
) -> Result<(StatusCode, Json<ReflectionPolicy>), Response> {
    state
        .guard
        .register_policy(policy)
        .await
        .map(|p| (StatusCode::CREATED, Json(p)))
        .map_err(|e| {
            let status = match e {
                BrokerError::InvalidArgument(_) => StatusCode::BAD_REQUEST,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            (status, Json(serde_json::json!({ "error": e.to_string() }))).into_response()
        })
}

async fn delete_policy(
    State(state): State<ReflectionState>,
    Path((ns, stream)): Path<(String, String)>,
) -> impl IntoResponse {
    let deleted = state.guard.delete_policy(&ns, &stream).await;
    let status = if deleted {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    (status, Json(serde_json::json!({ "deleted": deleted })))
}
