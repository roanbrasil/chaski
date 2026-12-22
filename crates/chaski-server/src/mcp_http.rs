//! Native MCP `2026-07-28` Stateless Streamable HTTP endpoint (`/mcp`)
//! and Admin MCP Proxy management API (`/admin/v1/mcp/*`).

use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chaski_agents::{TaskManager, TaskState};
use chaski_auth::{SecurityManager, ToolDecision, ToolEvaluationRequest};
use chaski_core::now_ns;
use chaski_gateway_mcp::{
    JsonRpcRequest, McpError, McpGateway, RequestContext, UpstreamServerConfig,
    WebhookTriggerConfig,
};
use serde_json::{Value, json};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;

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

    let admin_routes = Router::new()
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
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_mcp_admin_when_enforcing,
        ));

    Router::new()
        .route("/mcp", post(handle_mcp_post))
        .merge(admin_routes)
        .with_state(state)
}

async fn require_mcp_admin_when_enforcing(
    State(state): State<McpState>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if !state.security.is_enforcing() {
        return next.run(req).await;
    }
    let auth_hdr = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok());
    let mtls_hdr = req
        .headers()
        .get("x-client-cert-subject")
        .and_then(|v| v.to_str().ok());
    match state.security.authenticate(auth_hdr, mtls_hdr).await {
        Ok(principal) if principal.is_admin() => next.run(req).await,
        Ok(principal) => (
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": format!("admin role required for MCP admin endpoints (caller: {})", principal.subject),
                "code": "forbidden"
            })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "error": err.to_string(),
                "code": "unauthorized"
            })),
        )
            .into_response(),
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
        .unwrap_or("default")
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
    }
}

#[allow(clippy::too_many_lines)]
async fn handle_mcp_post(
    State(state): State<McpState>,
    headers: HeaderMap,
    Json(req): Json<JsonRpcRequest>,
) -> Response {
    let mut ctx = extract_context(&headers);

    // Derive verified agent identity from Authorization credentials when present,
    // enforce AuthN across ALL MCP methods (including `subscriptions/listen`) when enforcing,
    // and NEVER skip ToolSandbox evaluation when `X-Chaski-Agent-Id` is omitted.
    let auth_hdr = headers.get("authorization").and_then(|v| v.to_str().ok());
    let mtls_hdr = headers
        .get("x-client-cert-subject")
        .and_then(|v| v.to_str().ok());
    if auth_hdr.is_some() || state.security.is_enforcing() {
        match state.security.authenticate(auth_hdr, mtls_hdr).await {
            Ok(principal) if principal.auth_method != "anonymous" => {
                ctx.agent_id = principal.subject;
            }
            Ok(_) => {}
            Err(err) => {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": req.id,
                        "error": { "code": -32001, "message": err.to_string() }
                    })),
                )
                    .into_response();
            }
        }
    }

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
        return Sse::new(stream)
            .keep_alive(KeepAlive::default())
            .into_response();
    }

    // Policy-as-Code Least-Privilege Tool Sandboxing & Auto-HITL Escalation (#151)
    if req.method == "tools/call" {
        let effective_agent = if ctx.agent_id.trim().is_empty() {
            "anonymous".to_owned()
        } else {
            ctx.agent_id.clone()
        };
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
        let eval_req = ToolEvaluationRequest {
            agent_id: effective_agent,
            tool_name: tool_name.clone(),
            arguments: arguments.clone(),
            stream: arguments
                .get("stream")
                .and_then(Value::as_str)
                .map(str::to_owned),
            estimated_cost_usd: arguments
                .get("estimated_cost_usd")
                .or_else(|| arguments.get("amount_usd"))
                .and_then(Value::as_f64),
        };
        match state.security.evaluate_tool_call(&eval_req).await {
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
                let deadline = now_ns().saturating_add(300_000_000_000);
                let task_id = if !ctx.task_id.is_empty()
                    && state.tasks.get_task(&ctx.task_id).await.is_some()
                {
                    ctx.task_id.clone()
                } else {
                    let created = state
                        .tasks
                        .submit_task(
                            &ctx.namespace,
                            format!("mcp.{tool_name}"),
                            Some(ctx.agent_id.clone()),
                            None,
                            arguments.clone(),
                            deadline,
                        )
                        .await;
                    let _ = state
                        .tasks
                        .transition(&created.task_id, TaskState::Working, None, None)
                        .await;
                    created.task_id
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
    if state.gateway.triggers().unregister(&id).await {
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
