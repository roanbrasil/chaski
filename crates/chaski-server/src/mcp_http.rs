//! Native MCP `2026-07-28` Stateless Streamable HTTP endpoint (`/mcp`)
//! and Admin MCP Proxy management API (`/admin/v1/mcp/*`).

use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Extension, Json, Router};
use chaski_agents::{ApprovalRequest, Permission, ProposedAction, TaskManager, TaskState};
use chaski_auth::{Action, SecurityManager, ToolDecision};
use chaski_core::{normalize_namespace, now_ns};
use chaski_gateway_mcp::{
    HEADER_MISMATCH, JsonRpcRequest, McpError, McpGateway, RequestContext,
    SUPPORTED_PROTOCOL_VERSIONS, UNSUPPORTED_PROTOCOL_VERSION, UpstreamServerConfig,
    WebhookTriggerConfig, requested_version,
};
use serde_json::{Value, json};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;
use tracing::warn;

use crate::boundary::Caller;

#[derive(Clone)]
struct McpState {
    gateway: Arc<McpGateway>,
    security: Arc<SecurityManager>,
    tasks: Arc<TaskManager>,
}

/// Builds the `/mcp` and `/admin/v1/mcp/*` Axum router.
pub fn build_mcp_router(
    gateway: Arc<McpGateway>,
    security: Arc<SecurityManager>,
    tasks: Arc<TaskManager>,
) -> Router {
    let state = McpState {
        gateway,
        security,
        tasks,
    };

    Router::new()
        .route("/mcp", post(handle_mcp_post))
        .route(
            "/admin/v1/mcp/servers",
            get(list_servers).post(register_server),
        )
        .route("/admin/v1/mcp/servers/{name}", delete(unregister_server))
        .route(
            "/admin/v1/mcp/triggers",
            get(list_triggers).post(register_trigger),
        )
        .route("/admin/v1/mcp/triggers/{id}", delete(unregister_trigger))
        .route(
            "/admin/v1/mcp/triggers/{id}/dispatch",
            post(dispatch_trigger),
        )
        .route("/admin/v1/mcp/stats", get(gateway_stats))
        .with_state(state)
}

const VERSION_HEADER: &str = "mcp-protocol-version";

/// Refuses a request in a version this server does not speak. `initialize` negotiates it instead.
fn check_version(headers: &HeaderMap, req: &JsonRpcRequest) -> Result<(), Response> {
    if req.method == "initialize" {
        return Ok(());
    }
    let refuse = |code: i32, message: &str, data: Value| {
        let body = json!({ "jsonrpc": "2.0", "id": req.id,
            "error": { "code": code, "message": message, "data": data } });
        Err((StatusCode::BAD_REQUEST, Json(body)).into_response())
    };
    let header = headers
        .get(VERSION_HEADER)
        .map(|v| v.to_str().unwrap_or("unreadable"));
    let meta = requested_version(req.params.as_ref());
    if let (Some(header), Some(meta)) = (header, meta)
        && header != meta
    {
        return refuse(
            HEADER_MISMATCH,
            "the MCP-Protocol-Version header and _meta name different versions",
            json!({ "header": header, "body": meta }),
        );
    }
    match meta.or(header) {
        Some(version) if !SUPPORTED_PROTOCOL_VERSIONS.contains(&version) => refuse(
            UNSUPPORTED_PROTOCOL_VERSION,
            "unsupported protocol version",
            json!({ "supported": SUPPORTED_PROTOCOL_VERSIONS, "requested": version }),
        ),
        _ => Ok(()),
    }
}

/// `subscriptions/listen`: confirms the subscription, then sends the changes that the client
/// asked for. The only ones this server has are changes to the tool list.
fn listen(state: &McpState, caller: Caller, req: &JsonRpcRequest) -> Response {
    let changes = state.gateway.subscribe_notifications();
    let wanted = req
        .params
        .as_ref()
        .and_then(|p| p.get("notifications"))
        .is_none_or(|n| n["toolsListChanged"] == true);
    let meta = json!({ "io.modelcontextprotocol/subscriptionId": req.id });
    let honored = if wanted {
        json!({ "toolsListChanged": true })
    } else {
        json!({})
    };
    let confirmed = json!({
        "jsonrpc": "2.0",
        "method": "notifications/subscriptions/acknowledged",
        "params": { "_meta": meta, "notifications": honored }
    });
    let send = |message: &Value| {
        Ok::<_, Infallible>(
            SseEvent::default()
                .event("message")
                .data(message.to_string()),
        )
    };
    let first = futures::stream::iter([send(&confirmed)]);
    let changes = BroadcastStream::new(changes).filter_map(move |item| {
        let change = item.ok().filter(|_| wanted)?;
        let mut change = serde_json::to_value(change).ok()?;
        let params = &mut change["params"];
        if !params.is_object() {
            *params = json!({});
        }
        params["_meta"] = meta.clone();
        Some(send(&change))
    });
    let changes = futures::StreamExt::take_while(changes, move |_| {
        let caller = caller.clone();
        async move { caller.is_active().await }
    });
    Sse::new(futures::StreamExt::chain(first, changes))
        .keep_alive(KeepAlive::default())
        .into_response()
}

/// Runs an approved call to its end, even if the client disconnects, and closes the task that
/// existed only to ask for the approval.
async fn run_approved(
    state: McpState,
    mut ctx: RequestContext,
    req: JsonRpcRequest,
    approval: ApprovalRequest,
) -> Response {
    ctx.task_id.clone_from(&approval.task_id);
    let run = tokio::spawn(async move {
        let response = state.gateway.handle_rpc(ctx, req).await;
        let task = state.tasks.get_task(&approval.task_id).await;
        if task.is_some_and(|t| t.capability == format!("mcp.{}", approval.action)) {
            let failure = match (&response.error, &response.result) {
                (Some(error), _) => Some(error.message.clone()),
                (None, Some(result)) if result["isError"] == true => {
                    Some("the tool reported an error".to_owned())
                }
                _ => None,
            };
            let outcome = if failure.is_some() {
                TaskState::Failed
            } else {
                TaskState::Completed
            };
            if let Err(err) = state
                .tasks
                .transition(&approval.task_id, outcome, None, failure)
                .await
            {
                warn!(task_id = %approval.task_id, error = %err, "could not close an approved call");
            }
        }
        response
    });
    match run.await {
        Ok(response) => Json(response).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

fn extract_context(headers: &HeaderMap) -> RequestContext {
    let agent_id = headers
        .get("x-chaski-agent-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let namespace = headers
        .get("x-chaski-namespace")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let task_id = headers
        .get("x-chaski-task-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let traceparent = headers
        .get("traceparent")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let mcp_method = headers
        .get("mcp-method")
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned);
    let mcp_name = headers
        .get("mcp-name")
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned);

    RequestContext {
        agent_id,
        namespace,
        task_id,
        traceparent,
        mcp_method,
        mcp_name,
        protocol_version: headers
            .get(VERSION_HEADER)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned(),
        principal: None,
    }
}

#[allow(clippy::too_many_lines)]
async fn handle_mcp_post(
    caller: Option<Extension<Caller>>,
    State(state): State<McpState>,
    headers: HeaderMap,
    Json(req): Json<JsonRpcRequest>,
) -> Response {
    let caller = caller.map_or_else(
        || Caller::unverified(Arc::clone(&state.security)),
        |Extension(caller)| caller,
    );
    if let Err(refused) = check_version(&headers, &req) {
        return refused;
    }
    if req.id.is_none() && req.method.starts_with("notifications/") {
        // Nothing to do for any of them, and a notification gets no answer.
        return StatusCode::ACCEPTED.into_response();
    }
    if req.method == "subscriptions/listen" {
        return listen(&state, caller, &req);
    }

    let mut ctx = extract_context(&headers);
    if caller.is_verified() {
        ctx = ctx.with_principal(caller.principal());
    }
    if ctx.namespace.is_empty() {
        "default".clone_into(&mut ctx.namespace);
    }

    // Policy-as-Code Least-Privilege Tool Sandboxing & Auto-HITL Escalation (#151)
    if req.method == "tools/call" {
        let params_ref = req.params.as_ref();
        let tool_name = params_ref
            .and_then(|p| p.get("name"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let arguments = params_ref
            .and_then(|p| p.get("arguments"))
            .cloned()
            .unwrap_or_else(|| json!({}));
        match state
            .gateway
            .evaluate_sandbox(&ctx, &tool_name, &arguments)
            .await
        {
            ToolDecision::Allow => {}
            ToolDecision::Deny { policy_id, reason } => {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": req.id,
                        "error": {
                            "code": -32003,
                            "message": format!("Tool sandbox denied: {reason}"),
                            "data": { "policy_id": policy_id, "decision": "deny" }
                        }
                    })),
                )
                    .into_response();
            }
            ToolDecision::EscalateHitl {
                policy_id,
                reason,
                risk_level,
            } => {
                // This runs before the tool's own checks, and it writes to the task registry.
                let ns = normalize_namespace(&ctx.namespace);
                if caller
                    .check(Action::ManageAgents, &ns, "agents")
                    .await
                    .is_err()
                {
                    return (
                        StatusCode::FORBIDDEN,
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": req.id,
                            "error": {
                                "code": -32003,
                                "message": format!("cannot request an approval in namespace '{ns}'")
                            }
                        })),
                    )
                        .into_response();
                }
                let proposed = ProposedAction {
                    namespace: ns,
                    agent_id: ctx.agent_id.clone(),
                    task_id: Some(ctx.task_id.clone()).filter(|id| !id.is_empty()),
                    action: tool_name.clone(),
                    args: arguments,
                    reason: reason.clone(),
                    deadline_ns: now_ns().saturating_add(300_000_000_000),
                };
                let approval = match state.tasks.ask_permission(proposed).await {
                    Ok(Permission::Granted(approval)) => {
                        return run_approved(state, ctx, req, approval).await;
                    }
                    Ok(Permission::Waiting(approval)) => approval,
                    Err(err) => return McpHttpError(McpError::Agent(err)).into_response(),
                };
                let pending = json!({
                    "status": "hitl_approval_required",
                    "approval_id": approval.approval_id,
                    "task_id": approval.task_id,
                    "policy_id": policy_id,
                    "risk_level": risk_level,
                    "reason": reason
                });
                // Also a tool result, because MCP clients accept nothing else as an answer.
                let mut result = pending.clone();
                result["isError"] = json!(true);
                result["resultType"] = json!("complete");
                result["structuredContent"] = pending;
                result["content"] = json!([{ "type": "text", "text": format!(
                    "Not done yet: a person has to approve this call (approval {}). \
                     Repeat it with the same arguments once it is approved.",
                    approval.approval_id
                )}]);
                // MCP clients take 202 for "no answer follows".
                let status = if headers.contains_key(VERSION_HEADER) {
                    StatusCode::OK
                } else {
                    StatusCode::ACCEPTED
                };
                let body = json!({ "jsonrpc": "2.0", "id": req.id, "result": result });
                return (status, Json(body)).into_response();
            }
        }
    }

    let resp = state.gateway.handle_rpc(ctx, req).await;
    Json(resp).into_response()
}

async fn list_servers(State(state): State<McpState>) -> Json<serde_json::Value> {
    let servers = state.gateway.list_upstreams();
    Json(json!({ "servers": servers }))
}

async fn register_server(
    State(state): State<McpState>,
    Json(config): Json<UpstreamServerConfig>,
) -> Result<(StatusCode, Json<serde_json::Value>), Response> {
    if !config.allow_private_urls
        && let Err(violation) = state.security.egress().validate_url(&config.endpoint).await
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": violation.to_string() })),
        )
            .into_response());
    }
    let summary = state
        .gateway
        .register_upstream_http(config)
        .await
        .map_err(|e| McpHttpError(e).into_response())?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(summary).unwrap_or_default()),
    ))
}

async fn unregister_server(
    State(state): State<McpState>,
    Path(name): Path<String>,
) -> Result<StatusCode, McpHttpError> {
    if state.gateway.unregister_upstream(&name).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(McpHttpError(McpError::NotFound(format!(
            "upstream server '{name}'"
        ))))
    }
}

async fn gateway_stats(State(state): State<McpState>) -> Json<serde_json::Value> {
    let snapshot = state.gateway.stats();
    Json(serde_json::to_value(snapshot).unwrap_or_default())
}

async fn list_triggers(State(state): State<McpState>) -> Json<serde_json::Value> {
    let triggers = state.gateway.triggers().list();
    Json(json!({ "triggers": triggers }))
}

async fn register_trigger(
    State(state): State<McpState>,
    Json(config): Json<WebhookTriggerConfig>,
) -> Result<(StatusCode, Json<serde_json::Value>), McpHttpError> {
    let summary = state.gateway.triggers().register(config).await?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(summary).unwrap_or_default()),
    ))
}

async fn unregister_trigger(
    State(state): State<McpState>,
    Path(id): Path<String>,
) -> Result<StatusCode, McpHttpError> {
    if state.gateway.triggers().unregister(&id).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(McpHttpError(McpError::NotFound(format!(
            "webhook trigger '{id}'"
        ))))
    }
}

async fn dispatch_trigger(
    State(state): State<McpState>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, McpHttpError> {
    let report = state.gateway.triggers().dispatch_pending(&id).await?;
    Ok(Json(serde_json::to_value(report).unwrap_or_default()))
}

struct McpHttpError(McpError);

impl From<McpError> for McpHttpError {
    fn from(value: McpError) -> Self {
        Self(value)
    }
}

impl IntoResponse for McpHttpError {
    fn into_response(self) -> Response {
        let error = match self.0 {
            McpError::Broker(error) | McpError::Agent(chaski_agents::AgentError::Broker(error)) => {
                return crate::http::HttpError(error).into_response();
            }
            error => error,
        };
        let status = match &error {
            McpError::InvalidParams(_) | McpError::SsrfBlocked(_) => StatusCode::BAD_REQUEST,
            McpError::Forbidden(_) => StatusCode::FORBIDDEN,
            McpError::RateLimited(_) => StatusCode::TOO_MANY_REQUESTS,
            McpError::NotFound(_) | McpError::MethodNotFound(_) => StatusCode::NOT_FOUND,
            McpError::Upstream { .. } => StatusCode::BAD_GATEWAY,
            McpError::Broker(_) | McpError::Agent(_) | McpError::Schema(_) | McpError::Json(_) => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        (status, Json(json!({ "error": error.to_string() }))).into_response()
    }
}
