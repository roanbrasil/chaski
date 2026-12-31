//! Event-Driven DAG Workflow Orchestrator REST API (`/admin/v1/dags/*`, `#142`).

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_agents::{AgentError, DagOrchestrator, StartDagRequest};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Clone)]
struct DagState {
    orchestrator: Arc<DagOrchestrator>,
}

/// Builds the `/admin/v1/dags/*` Axum router.
pub fn build_dag_router(orchestrator: Arc<DagOrchestrator>) -> Router {
    let state = DagState { orchestrator };
    Router::new()
        .route("/admin/v1/dags", get(list_dags).post(start_dag))
        .route("/admin/v1/dags/{id}", get(get_dag))
        .route(
            "/admin/v1/dags/{id}/nodes/{node_id}/start",
            post(start_node),
        )
        .route(
            "/admin/v1/dags/{id}/nodes/{node_id}/complete",
            post(complete_node),
        )
        .route("/admin/v1/dags/{id}/nodes/{node_id}/fail", post(fail_node))
        .with_state(state)
}

async fn list_dags(State(state): State<DagState>) -> Json<Value> {
    let dags = state.orchestrator.list_dags();
    Json(json!({ "dags": dags }))
}

async fn start_dag(
    State(state): State<DagState>,
    Json(req): Json<StartDagRequest>,
) -> Result<(StatusCode, Json<Value>), Response> {
    state
        .orchestrator
        .start_dag(req)
        .await
        .map(|dag| {
            (
                StatusCode::CREATED,
                Json(serde_json::to_value(dag).unwrap_or_default()),
            )
        })
        .map_err(agent_err_response)
}

async fn get_dag(
    State(state): State<DagState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Response> {
    state
        .orchestrator
        .get_dag(&id)
        .map(|dag| Json(serde_json::to_value(dag).unwrap_or_default()))
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": format!("DAG '{id}' not found") })),
            )
                .into_response()
        })
}

async fn start_node(
    State(state): State<DagState>,
    Path((id, node_id)): Path<(String, String)>,
) -> Result<Json<Value>, Response> {
    state
        .orchestrator
        .start_node(&id, &node_id)
        .await
        .map(|dag| Json(serde_json::to_value(dag).unwrap_or_default()))
        .map_err(agent_err_response)
}

#[derive(Debug, Default, Deserialize)]
struct CompleteNodeBody {
    #[serde(default)]
    output: Value,
}

async fn complete_node(
    State(state): State<DagState>,
    Path((id, node_id)): Path<(String, String)>,
    Json(body): Json<CompleteNodeBody>,
) -> Result<Json<Value>, Response> {
    state
        .orchestrator
        .complete_node(&id, &node_id, body.output)
        .await
        .map(|res| Json(serde_json::to_value(res).unwrap_or_default()))
        .map_err(agent_err_response)
}

#[derive(Debug, Default, Deserialize)]
struct FailNodeBody {
    #[serde(default)]
    reason: String,
}

async fn fail_node(
    State(state): State<DagState>,
    Path((id, node_id)): Path<(String, String)>,
    Json(body): Json<FailNodeBody>,
) -> Result<Json<Value>, Response> {
    let reason = if body.reason.trim().is_empty() {
        "node failed"
    } else {
        body.reason.as_str()
    };
    state
        .orchestrator
        .fail_node(&id, &node_id, reason)
        .await
        .map(|dag| Json(serde_json::to_value(dag).unwrap_or_default()))
        .map_err(agent_err_response)
}

fn agent_err_response(err: AgentError) -> Response {
    let status = match err {
        AgentError::Broker(err) => return crate::http::HttpError(err).into_response(),
        AgentError::NotFound(_) => StatusCode::NOT_FOUND,
        AgentError::InvalidArgument(_) | AgentError::InvalidTransition { .. } => {
            StatusCode::BAD_REQUEST
        }
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(json!({ "error": err.to_string() }))).into_response()
}
