//! HTTP REST API for Agent Registry, Capability Routing, Task FSM, Action-Bound HITL,
//! Live Steering, and Shared KV/Object State.

use std::sync::Arc;

use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_agents::{
    AgentCard, AgentError, AgentRegistry, CosineSemanticRouter, NewTask, ObjectStore, ReplicatedKv,
    RoutingStrategy, TaskManager, TaskRecord, TaskState,
};
use chaski_auth::{Action, AuthError};
use chaski_core::now_ns;
use serde::Deserialize;

use crate::boundary::{Caller, auth_error_response};

#[derive(Clone)]
struct AgentsState {
    preview: Arc<crate::subscription_preview::PreviewCache>,
    registry: Arc<AgentRegistry>,
    tasks: Arc<TaskManager>,
    kv: Arc<ReplicatedKv>,
    objects: Arc<ObjectStore>,
}

/// Builds the `/admin/v1/{agents,tasks,approvals,kv,objects}` REST router.
pub fn build_agents_router(
    registry: Arc<AgentRegistry>,
    tasks: Arc<TaskManager>,
    kv: Arc<ReplicatedKv>,
    objects: Arc<ObjectStore>,
) -> Router {
    let state = AgentsState {
        preview: Arc::default(),
        registry,
        tasks,
        kv,
        objects,
    };

    Router::new()
        .route("/admin/v1/agents", get(list_agents).post(register_agent))
        .route(
            "/admin/v1/agents/{ns}/{agent_id}",
            axum::routing::delete(deregister_agent),
        )
        .route(
            "/admin/v1/agents/{ns}/{agent_id}/heartbeat",
            post(agent_heartbeat),
        )
        .route(
            "/admin/v1/agents/{ns}/{agent_id}/circuit",
            get(agent_circuit_status),
        )
        .route(
            "/admin/v1/agents/{ns}/{agent_id}/health/failure",
            post(agent_record_failure),
        )
        .route(
            "/admin/v1/agents/{ns}/{agent_id}/health/success",
            post(agent_record_success),
        )
        .route(
            "/admin/v1/agents/{ns}/{agent_id}/circuit/reset",
            post(agent_circuit_reset),
        )
        .route(
            "/admin/v1/agents/subscriptions/preview",
            post(subscription_preview),
        )
        .route("/admin/v1/agents/route", post(route_capability))
        .route(
            "/admin/v1/agents/route/semantic",
            post(route_semantic_intent),
        )
        .route(
            "/admin/v1/agents/canary",
            get(list_canary_policies).post(set_canary_policy),
        )
        .route(
            "/admin/v1/agents/canary/{ns}/{capability}",
            axum::routing::delete(delete_canary_policy),
        )
        .route("/admin/v1/tasks", get(list_tasks).post(submit_task))
        .route("/admin/v1/tasks/{task_id}", get(get_task))
        .route(
            "/admin/v1/tasks/{task_id}/transition",
            post(transition_task),
        )
        .route("/admin/v1/tasks/{task_id}/cancel", post(cancel_task))
        .route("/admin/v1/tasks/{task_id}/steer", post(steer_task))
        .route(
            "/admin/v1/tasks/{task_id}/approvals",
            post(request_approval),
        )
        .route("/admin/v1/approvals", get(list_approvals))
        .route(
            "/admin/v1/approvals/{approval_id}/resolve",
            post(resolve_approval),
        )
        .route(
            "/admin/v1/kv/{ns}/{key}",
            get(kv_get).put(kv_put).delete(kv_delete),
        )
        .route("/admin/v1/objects", post(put_object))
        .route("/admin/v1/objects/{hash}", get(get_object))
        .with_state(state)
        .layer(axum::middleware::from_fn(crate::boundary::finish_request))
}

#[derive(Debug, Deserialize)]
struct NsQuery {
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    pending: bool,
}

async fn list_agents(
    State(state): State<AgentsState>,
    Query(q): Query<NsQuery>,
) -> Json<serde_json::Value> {
    let current = now_ns();
    let agents: Vec<serde_json::Value> = state
        .registry
        .list(&q.namespace)
        .into_iter()
        .map(|a| {
            let healthy = a.is_healthy(current);
            let mut val = serde_json::to_value(&a).unwrap_or_default();
            if let Some(obj) = val.as_object_mut() {
                obj.insert("healthy".to_owned(), serde_json::Value::Bool(healthy));
            }
            val
        })
        .collect();
    Json(serde_json::json!({ "agents": agents }))
}

async fn register_agent(
    State(state): State<AgentsState>,
    Json(card): Json<AgentCard>,
) -> Result<(StatusCode, Json<AgentCard>), AgentHttpError> {
    let saved = state.registry.register(card).await?;
    Ok((StatusCode::CREATED, Json(saved)))
}

async fn deregister_agent(
    State(state): State<AgentsState>,
    Path((ns, agent_id)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, AgentHttpError> {
    let removed = state.registry.deregister(&ns, &agent_id).await?;
    Ok(Json(serde_json::json!({ "deleted": removed })))
}

#[derive(Debug, Deserialize)]
struct HeartbeatBody {
    in_flight: Option<u32>,
}

async fn agent_heartbeat(
    State(state): State<AgentsState>,
    Path((ns, agent_id)): Path<(String, String)>,
    Json(body): Json<HeartbeatBody>,
) -> Result<Json<AgentCard>, AgentHttpError> {
    let card = state
        .registry
        .heartbeat(&ns, &agent_id, body.in_flight)
        .await?;
    Ok(Json(card))
}

#[derive(Debug, Default, Deserialize)]
struct CircuitFailureBody {
    #[serde(default)]
    threshold: Option<u32>,
    #[serde(default)]
    cooldown_ms: Option<u64>,
}

async fn agent_circuit_status(
    State(state): State<AgentsState>,
    Path((ns, agent_id)): Path<(String, String)>,
) -> Result<Json<chaski_agents::AgentCircuitSnapshot>, AgentHttpError> {
    let snap = state.registry.circuit_status(&ns, &agent_id).await?;
    Ok(Json(snap))
}

async fn agent_record_failure(
    State(state): State<AgentsState>,
    Path((ns, agent_id)): Path<(String, String)>,
    body: Option<Json<CircuitFailureBody>>,
) -> Result<Json<chaski_agents::AgentCircuitSnapshot>, AgentHttpError> {
    let b = body.map(|j| j.0).unwrap_or_default();
    let snap = state
        .registry
        .record_failure(&ns, &agent_id, b.threshold, b.cooldown_ms)
        .await?;
    Ok(Json(snap))
}

async fn agent_record_success(
    State(state): State<AgentsState>,
    Path((ns, agent_id)): Path<(String, String)>,
) -> Result<Json<chaski_agents::AgentCircuitSnapshot>, AgentHttpError> {
    let snap = state.registry.record_success(&ns, &agent_id).await?;
    Ok(Json(snap))
}

async fn agent_circuit_reset(
    State(state): State<AgentsState>,
    Path((ns, agent_id)): Path<(String, String)>,
) -> Result<Json<chaski_agents::AgentCircuitSnapshot>, AgentHttpError> {
    let snap = state.registry.reset_circuit(&ns, &agent_id).await?;
    Ok(Json(snap))
}

async fn list_canary_policies(State(state): State<AgentsState>) -> impl IntoResponse {
    let policies = state.registry.list_canary_policies();
    (
        StatusCode::OK,
        Json(serde_json::json!({ "policies": policies })),
    )
}

async fn set_canary_policy(
    State(state): State<AgentsState>,
    Json(policy): Json<chaski_agents::CanaryPolicy>,
) -> Result<(StatusCode, Json<chaski_agents::CanaryPolicy>), AgentHttpError> {
    let saved = state.registry.set_canary_policy(policy).await?;
    Ok((StatusCode::CREATED, Json(saved)))
}

async fn delete_canary_policy(
    State(state): State<AgentsState>,
    Path((ns, capability)): Path<(String, String)>,
) -> Result<Response, AgentHttpError> {
    let deleted = state
        .registry
        .delete_canary_policy(&ns, &capability)
        .await?;
    let status = if deleted {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    Ok((status, Json(serde_json::json!({ "deleted": deleted }))).into_response())
}

#[derive(Debug, Deserialize)]
struct RouteBody {
    #[serde(default)]
    namespace: String,
    capability: String,
    task_id: Option<String>,
    #[serde(default)]
    strategy: RoutingStrategy,
}

async fn route_capability(
    State(state): State<AgentsState>,
    Json(body): Json<RouteBody>,
) -> Result<Json<AgentCard>, AgentHttpError> {
    let card = state
        .registry
        .route_capability(
            &body.namespace,
            &body.capability,
            body.task_id.as_deref(),
            body.strategy,
        )
        .await?;
    Ok(Json(card))
}

#[derive(Debug, Deserialize)]
struct SemanticRouteBody {
    #[serde(default)]
    namespace: String,
    intent: String,
    #[serde(default = "default_min_similarity")]
    min_similarity: f32,
}

const fn default_min_similarity() -> f32 {
    0.15
}

async fn subscription_preview(
    State(state): State<AgentsState>,
    headers: axum::http::HeaderMap,
    Json(req): Json<crate::subscription_preview::Preview>,
) -> Response {
    const HEADER: &str = "chaski-matcher";
    let matcher = match req.matcher() {
        Ok(value) => value,
        Err(status) => return status.into_response(),
    };
    let mut pins = headers.get_all(HEADER).iter();
    let revision = [(HEADER, matcher.as_str())];
    if let Some(pin) = pins.next() {
        if pins.next().is_some() {
            return (StatusCode::BAD_REQUEST, revision).into_response();
        }
        if pin.as_bytes() != matcher.as_bytes() {
            return (StatusCode::CONFLICT, revision).into_response();
        }
    }
    (
        revision,
        state.preview.evaluate(req, &state.registry).await.map(Json),
    )
        .into_response()
}

async fn route_semantic_intent(
    State(state): State<AgentsState>,
    Json(body): Json<SemanticRouteBody>,
) -> Result<Json<serde_json::Value>, AgentHttpError> {
    let candidates = state.registry.semantic_candidates(&body.namespace).await;
    let router = CosineSemanticRouter::new(body.min_similarity);
    let ranked = router.rank_candidates(&body.intent, &candidates);
    let selected = ranked
        .iter()
        .find(|m| m.score >= body.min_similarity)
        .map(|m| m.agent_id.clone());
    Ok(Json(serde_json::json!({
        "intent": body.intent,
        "selected_agent_id": selected,
        "min_similarity": body.min_similarity,
        "matches": ranked,
    })))
}

// --- Tasks & HITL ---

async fn list_tasks(
    State(state): State<AgentsState>,
    Query(q): Query<NsQuery>,
) -> Json<serde_json::Value> {
    let tasks = state.tasks.list_tasks(&q.namespace).await;
    Json(serde_json::json!({ "tasks": tasks }))
}

#[derive(Debug, Deserialize)]
struct SubmitTaskBody {
    #[serde(default)]
    namespace: String,
    capability: String,
    parent_task_id: Option<String>,
    #[serde(default)]
    input: serde_json::Value,
    #[serde(default)]
    deadline_ns: i64,
}

async fn submit_task(
    State(state): State<AgentsState>,
    Json(body): Json<SubmitTaskBody>,
) -> Result<(StatusCode, Json<serde_json::Value>), AgentHttpError> {
    let routed = state
        .registry
        .route_capability(
            &body.namespace,
            &body.capability,
            None,
            RoutingStrategy::LeastLoaded,
        )
        .await
        .ok()
        .map(|c| c.agent_id);
    let task = state
        .tasks
        .submit(NewTask {
            namespace: body.namespace,
            capability: body.capability,
            holds_slot: routed.is_some(),
            assigned_agent_id: routed,
            parent_task_id: body.parent_task_id,
            input: body.input,
            deadline_ns: body.deadline_ns,
            ..NewTask::default()
        })
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(task).unwrap_or_default()),
    ))
}

/// Fetches a task the caller may see. A task of another tenant looks like one that does not exist.
async fn visible_task(
    state: &AgentsState,
    caller: Option<&Caller>,
    task_id: &str,
) -> Result<TaskRecord, Response> {
    let missing = || AgentHttpError(AgentError::TaskNotFound(task_id.to_owned())).into_response();
    let task = state.tasks.get_task(task_id).await.ok_or_else(missing)?;
    if let Some(caller) = caller {
        caller
            .check(Action::ManageAgents, &task.namespace, "agents")
            .await
            .map_err(|_| missing())?;
    }
    Ok(task)
}

async fn get_task(
    caller: Option<Extension<Caller>>,
    State(state): State<AgentsState>,
    Path(task_id): Path<String>,
) -> Result<Json<serde_json::Value>, Response> {
    let caller = caller.map(|Extension(caller)| caller);
    let task = visible_task(&state, caller.as_ref(), &task_id).await?;
    Ok(Json(serde_json::to_value(task).unwrap_or_default()))
}

#[derive(Debug, Deserialize)]
struct TransitionBody {
    state: TaskState,
    result: Option<serde_json::Value>,
    error: Option<String>,
}

/// Reports progress on a task. Only its assigned agent and operators may do that.
async fn transition_task(
    caller: Option<Extension<Caller>>,
    State(state): State<AgentsState>,
    Path(task_id): Path<String>,
    Json(body): Json<TransitionBody>,
) -> Result<Json<serde_json::Value>, Response> {
    if let Some(Extension(caller)) = caller
        && !caller.is_operator()
    {
        let task = visible_task(&state, Some(&caller), &task_id).await?;
        let assigned = task.assigned_agent_id.map(|id| format!("agent:{id}"));
        if assigned != Some(caller.principal().subject) {
            return Err(auth_error_response(&AuthError::Forbidden(
                "only the assigned agent may report on this task".to_owned(),
            )));
        }
    }
    let task = state
        .tasks
        .transition(&task_id, body.state, body.result, body.error)
        .await
        .map_err(|e| AgentHttpError(e).into_response())?;
    Ok(Json(serde_json::to_value(task).unwrap_or_default()))
}

#[derive(Debug, Deserialize)]
struct CancelBody {
    #[serde(default = "default_cancel_reason")]
    reason: String,
}

fn default_cancel_reason() -> String {
    "canceled by operator".to_owned()
}

async fn cancel_task(
    State(state): State<AgentsState>,
    Path(task_id): Path<String>,
    Json(body): Json<CancelBody>,
) -> Result<Json<serde_json::Value>, AgentHttpError> {
    let canceled = state.tasks.cancel_task(&task_id, &body.reason).await?;
    Ok(Json(serde_json::json!({ "canceled_tasks": canceled })))
}

#[derive(Debug, Deserialize)]
struct SteerBody {
    kind: String,
    payload: serde_json::Value,
    #[serde(default = "default_operator")]
    sender: String,
}

fn default_operator() -> String {
    "operator".to_owned()
}

async fn steer_task(
    State(state): State<AgentsState>,
    Path(task_id): Path<String>,
    Json(body): Json<SteerBody>,
) -> Result<Json<serde_json::Value>, AgentHttpError> {
    let sig = state
        .tasks
        .steer_task(&task_id, body.kind, body.payload, body.sender)
        .await?;
    Ok(Json(serde_json::to_value(sig).unwrap_or_default()))
}

#[derive(Debug, Deserialize)]
struct ApprovalRequestBody {
    action: String,
    args: serde_json::Value,
    reason: String,
    #[serde(default)]
    deadline_ns: i64,
}

async fn request_approval(
    State(state): State<AgentsState>,
    Path(task_id): Path<String>,
    Json(body): Json<ApprovalRequestBody>,
) -> Result<(StatusCode, Json<serde_json::Value>), AgentHttpError> {
    let req = state
        .tasks
        .request_approval(
            &task_id,
            body.action,
            body.args,
            body.reason,
            body.deadline_ns,
        )
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(req).unwrap_or_default()),
    ))
}

async fn list_approvals(
    State(state): State<AgentsState>,
    Query(q): Query<NsQuery>,
) -> Json<serde_json::Value> {
    let approvals = state.tasks.list_approvals(&q.namespace, q.pending).await;
    Json(serde_json::json!({ "approvals": approvals }))
}

#[derive(Debug, Deserialize)]
struct ResolveApprovalBody {
    granted: bool,
    #[serde(default = "default_operator")]
    decided_by: String,
    comment: Option<String>,
    expected_args_sha256: Option<String>,
}

async fn resolve_approval(
    caller: Option<axum::Extension<crate::boundary::Caller>>,
    State(state): State<AgentsState>,
    Path(approval_id): Path<String>,
    Json(mut body): Json<ResolveApprovalBody>,
) -> Result<Json<serde_json::Value>, axum::response::Response> {
    if let Some(axum::Extension(caller)) = caller {
        let approval = state
            .tasks
            .list_approvals("", false)
            .await
            .into_iter()
            .find(|a| a.approval_id == approval_id)
            .ok_or_else(|| {
                AgentHttpError(AgentError::ApprovalNotFound(approval_id.clone())).into_response()
            })?;
        caller
            .check_approval(&approval.namespace)
            .await
            .map_err(|e| crate::boundary::auth_error_response(&e))?;
        body.decided_by = caller.actor(&body.decided_by);
    }
    let res = state
        .tasks
        .resolve_approval(
            &approval_id,
            body.granted,
            body.decided_by,
            body.comment,
            body.expected_args_sha256.as_deref(),
        )
        .await
        .map_err(|e| AgentHttpError(e).into_response())?;
    Ok(Json(serde_json::to_value(res).unwrap_or_default()))
}

// --- Shared State: Versioned KV & Object Store ---

async fn kv_get(
    State(state): State<AgentsState>,
    Path((ns, key)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, AgentHttpError> {
    let entry = state.kv.get(&ns, &key)?;
    match entry {
        Some(e) => Ok(Json(serde_json::to_value(e).unwrap_or_default())),
        None => Err(AgentHttpError(AgentError::ObjectNotFound(format!(
            "{ns}/{key}"
        )))),
    }
}

#[derive(Debug, Deserialize)]
struct KvPutBody {
    value: serde_json::Value,
    expected_version: Option<u64>,
}

async fn kv_put(
    State(state): State<AgentsState>,
    Path((ns, key)): Path<(String, String)>,
    Json(body): Json<KvPutBody>,
) -> Result<Json<serde_json::Value>, AgentHttpError> {
    let put = state.kv.put(&ns, &key, body.value, body.expected_version);
    let entry = put.await?;
    Ok(Json(serde_json::to_value(entry).unwrap_or_default()))
}

async fn kv_delete(
    State(state): State<AgentsState>,
    Path((ns, key)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, AgentHttpError> {
    let deleted = state.kv.delete(&ns, &key).await?;
    Ok(Json(serde_json::json!({ "deleted": deleted })))
}

async fn put_object(
    State(state): State<AgentsState>,
    body: axum::body::Bytes,
) -> Result<(StatusCode, Json<serde_json::Value>), AgentHttpError> {
    let bytes = body.len();
    let hash = tokio::task::spawn_blocking(move || state.objects.put(&body))
        .await
        .map_err(|err| AgentError::Io(std::io::Error::other(err)))??;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({ "sha256": hash, "bytes": bytes })),
    ))
}

async fn get_object(
    State(state): State<AgentsState>,
    Path(hash): Path<String>,
) -> Result<axum::body::Bytes, AgentHttpError> {
    let data = state.objects.get(&hash)?;
    Ok(data)
}

pub(crate) struct AgentHttpError(AgentError);

impl From<AgentError> for AgentHttpError {
    fn from(err: AgentError) -> Self {
        Self(err)
    }
}

impl IntoResponse for AgentHttpError {
    fn into_response(self) -> Response {
        let error = match self.0 {
            AgentError::Broker(error) => return crate::http::HttpError(error).into_response(),
            error => error,
        };
        let status = match error {
            AgentError::AgentNotFound(_)
            | AgentError::TaskNotFound(_)
            | AgentError::ApprovalNotFound(_)
            | AgentError::ObjectNotFound(_)
            | AgentError::BudgetNotFound(_)
            | AgentError::ReservationNotFound(_)
            | AgentError::NotFound(_) => StatusCode::NOT_FOUND,
            AgentError::InvalidArgument(_) => StatusCode::BAD_REQUEST,
            AgentError::BudgetExceeded(_) => StatusCode::PAYMENT_REQUIRED,
            AgentError::NoHealthyAgent(_) => StatusCode::SERVICE_UNAVAILABLE,
            AgentError::InvalidTransition { .. }
            | AgentError::CasConflict { .. }
            | AgentError::ApprovalArgsMismatch { .. } => StatusCode::CONFLICT,
            AgentError::InterceptorRejected { .. } => StatusCode::UNPROCESSABLE_ENTITY,
            AgentError::Broker(_)
            | AgentError::Store(_)
            | AgentError::Io(_)
            | AgentError::Serialization(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (
            status,
            Json(serde_json::json!({ "error": error.to_string() })),
        )
            .into_response()
    }
}
