//! Versioned Agent Prompt Registry REST API (`/admin/v1/prompts/*`, `#143`).

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use chaski_agents::{AgentError, PromptRegistry, RegisterPromptRequest};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Clone)]
struct PromptsState {
    registry: Arc<PromptRegistry>,
}

/// Builds the `/admin/v1/prompts/*` Axum router.
pub fn build_prompts_router(registry: Arc<PromptRegistry>) -> Router {
    let state = PromptsState { registry };
    Router::new()
        .route("/admin/v1/prompts", get(list_prompts).post(register_prompt))
        .route("/admin/v1/prompts/{name}", get(resolve_prompt))
        .route(
            "/admin/v1/prompts/{name}/aliases/{alias}",
            put(set_prompt_alias),
        )
        .route("/admin/v1/prompts/{name}/render", post(render_prompt))
        .with_state(state)
}

#[derive(Debug, Default, Deserialize)]
struct NamespaceQuery {
    #[serde(default)]
    namespace: String,
    #[serde(default, rename = "ref")]
    reference: String,
}

async fn list_prompts(
    State(state): State<PromptsState>,
    Query(query): Query<NamespaceQuery>,
) -> Json<Value> {
    let prompts = state.registry.list(&query.namespace);
    Json(json!({ "prompts": prompts }))
}

async fn register_prompt(
    State(state): State<PromptsState>,
    Json(req): Json<RegisterPromptRequest>,
) -> Result<(StatusCode, Json<Value>), Response> {
    state
        .registry
        .register(req)
        .await
        .map(|ver| {
            (
                StatusCode::CREATED,
                Json(serde_json::to_value(ver).unwrap_or_default()),
            )
        })
        .map_err(agent_err_response)
}

async fn resolve_prompt(
    State(state): State<PromptsState>,
    Path(name): Path<String>,
    Query(query): Query<NamespaceQuery>,
) -> Result<Json<Value>, Response> {
    state
        .registry
        .resolve(&query.namespace, &name, &query.reference)
        .map(|ver| Json(serde_json::to_value(ver).unwrap_or_default()))
        .map_err(agent_err_response)
}

#[derive(Debug, Deserialize)]
struct SetAliasBody {
    #[serde(default)]
    namespace: String,
    version: u32,
}

async fn set_prompt_alias(
    State(state): State<PromptsState>,
    Path((name, alias)): Path<(String, String)>,
    Json(body): Json<SetAliasBody>,
) -> Result<Json<Value>, Response> {
    state
        .registry
        .set_alias(&body.namespace, &name, &alias, body.version)
        .await
        .map(|summary| Json(serde_json::to_value(summary).unwrap_or_default()))
        .map_err(agent_err_response)
}

#[derive(Debug, Default, Deserialize)]
struct RenderPromptBody {
    #[serde(default)]
    namespace: String,
    #[serde(default, rename = "ref")]
    reference: String,
    #[serde(default)]
    variables: HashMap<String, String>,
    #[serde(default = "default_true")]
    strict: bool,
}

const fn default_true() -> bool {
    true
}

async fn render_prompt(
    State(state): State<PromptsState>,
    Path(name): Path<String>,
    Json(body): Json<RenderPromptBody>,
) -> Result<Json<Value>, Response> {
    state
        .registry
        .render(
            &body.namespace,
            &name,
            &body.reference,
            &body.variables,
            body.strict,
        )
        .map(|rendered| Json(serde_json::to_value(rendered).unwrap_or_default()))
        .map_err(agent_err_response)
}

fn agent_err_response(err: AgentError) -> Response {
    let status = match err {
        AgentError::Broker(err) => return crate::http::HttpError(err).into_response(),
        AgentError::NotFound(_) => StatusCode::NOT_FOUND,
        AgentError::InvalidArgument(_) => StatusCode::BAD_REQUEST,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(json!({ "error": err.to_string() }))).into_response()
}
