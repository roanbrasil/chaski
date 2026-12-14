//! Admin REST API for Agentic Evaluation & Regression Replay Harness (`#96`).
//!
//! - `POST /admin/v1/evals/compare` — Compare baseline vs candidate streams & gate release
//! - `GET /admin/v1/evals/history` — List historical evaluation reports from `_sys.evals`

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_core::{
    Broker, BrokerError, EvalCompareRequest, EvalReport, list_eval_history, run_eval_compare,
};
use serde::Deserialize;

#[derive(Clone)]
struct EvalState {
    broker: Arc<Broker>,
}

/// Builds the evaluation harness router.
pub fn build_eval_router(broker: Arc<Broker>) -> Router {
    let state = EvalState { broker };
    Router::new()
        .route("/admin/v1/evals/compare", post(compare_eval))
        .route("/admin/v1/evals/history", get(eval_history))
        .with_state(state)
}

async fn compare_eval(
    State(state): State<EvalState>,
    Json(req): Json<EvalCompareRequest>,
) -> Result<(StatusCode, Json<EvalReport>), Response> {
    run_eval_compare(&state.broker, &req)
        .await
        .map(|rep| (StatusCode::OK, Json(rep)))
        .map_err(|e| eval_err(&e))
}

#[derive(Debug, Deserialize)]
struct HistoryQuery {
    #[serde(default)]
    namespace: String,
    #[serde(default = "default_limit")]
    limit: usize,
}

const fn default_limit() -> usize {
    50
}

async fn eval_history(
    State(state): State<EvalState>,
    Query(q): Query<HistoryQuery>,
) -> Result<Json<serde_json::Value>, Response> {
    let reports = list_eval_history(&state.broker, &q.namespace, q.limit)
        .await
        .map_err(|e| eval_err(&e))?;
    Ok(Json(serde_json::json!({
        "count": reports.len(),
        "reports": reports,
    })))
}

fn eval_err(e: &BrokerError) -> Response {
    let status = match e {
        BrokerError::StreamNotFound { .. } => StatusCode::NOT_FOUND,
        BrokerError::InvalidArgument(_) => StatusCode::BAD_REQUEST,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(serde_json::json!({ "error": e.to_string() }))).into_response()
}
