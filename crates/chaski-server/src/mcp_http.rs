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
use chaski_agents::{TaskManager, TaskState};
use chaski_auth::{Action, SecurityManager, ToolDecision};
use chaski_core::{normalize_namespace, now_ns};
use chaski_gateway_mcp::{
    JsonRpcRequest, McpError, McpGateway, RequestContext, UpstreamServerConfig,
    WebhookTriggerConfig,
};
use serde_json::{Value, json};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;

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
        protocol_version: String::new(),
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
    // MCP 2026-07-28 `subscriptions/listen`: long-lived POST response SSE stream.
    if req.method == "subscriptions/listen" {
        let rx = state.gateway.subscribe_notifications();
        let stream = BroadcastStream::new(rx).filter_map(|item| match item {
            Ok(notification) => {
                let data = serde_json::to_string(&notification).unwrap_or_default();
                Some(Ok::<SseEvent, Infallible>(
                    SseEvent::default().event("message").data(data),
                ))
            }
            Err(_) => None,
        });
        let stream = futures::StreamExt::take_while(stream, move |_| {
            let caller = caller.clone();
            async move { caller.is_active().await }
        });
        return Sse::new(stream)
            .keep_alive(KeepAlive::default())
            .into_response();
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
                let own_task = state
                    .tasks
                    .get_task(&ctx.task_id)
                    .await
                    .filter(|task| normalize_namespace(&task.namespace) == ns);
                let deadline = now_ns().saturating_add(300_000_000_000);
                let task_id = if let Some(task) = own_task {
                    task.task_id
                } else {
                    let created = state
                        .tasks
                        .submit_task(
                            &ns,
                            format!("mcp.{tool_name}"),
                            Some(ctx.agent_id.clone()),
                            None,
                            arguments.clone(),
                            deadline,
                        )
                        .await;
                    match created {
                        Ok(task) => {
                            let _ = state
                                .tasks
                                .transition(&task.task_id, TaskState::Working, None, None)
                                .await;
                            task.task_id
                        }
                        Err(err) => {
                            return McpHttpError(McpError::Agent(err)).into_response();
                        }
                    }
                };
                let approval_id = state
                    .tasks
                    .request_approval(&task_id, &tool_name, arguments, &reason, deadline)
                    .await
                    .map(|a| a.approval_id)
                    .unwrap_or_default();

                return (
                    StatusCode::ACCEPTED,
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": req.id,
                        "result": {
                            "status": "hitl_approval_required",
                            "approval_id": approval_id,
                            "task_id": task_id,
                            "policy_id": policy_id,
                            "risk_level": risk_level,
                            "reason": reason
                        }
                    })),
                )
                    .into_response();
            }
        }
    }

    let resp = state.gateway.handle_rpc(ctx, req).await;
    Json(resp).into_response()
}

async fn list_servers(State(state): State<McpState>) -> Json<serde_json::Value> {
    let servers = state.gateway.list_upstreams().await;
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
    if state.gateway.unregister_upstream(&name).await {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(McpHttpError(McpError::NotFound(format!(
            "upstream server '{name}'"
        ))))
    }
}

async fn gateway_stats(State(state): State<McpState>) -> Json<serde_json::Value> {
    let snapshot = state.gateway.stats().await;
    Json(serde_json::to_value(snapshot).unwrap_or_default())
}

async fn list_triggers(State(state): State<McpState>) -> Json<serde_json::Value> {
    let triggers = state.gateway.triggers().list().await;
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
        let status = match &self.0 {
            McpError::InvalidParams(_) | McpError::SsrfBlocked(_) => StatusCode::BAD_REQUEST,
            McpError::Forbidden(_) => StatusCode::FORBIDDEN,
            McpError::RateLimited(_) => StatusCode::TOO_MANY_REQUESTS,
            McpError::NotFound(_) | McpError::MethodNotFound(_) => StatusCode::NOT_FOUND,
            McpError::Upstream { .. } => StatusCode::BAD_GATEWAY,
            McpError::Broker(_) | McpError::Agent(_) | McpError::Schema(_) | McpError::Json(_) => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        (status, Json(json!({ "error": self.0.to_string() }))).into_response()
    }
}
