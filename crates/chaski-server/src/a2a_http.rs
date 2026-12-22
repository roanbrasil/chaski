//! Native A2A `v1.0` HTTP endpoints:
//! - `GET /.well-known/agent-card.json`
//! - `POST /a2a` (JSON-RPC 2.0 + SSE streaming)
//! - `/a2a/v1/*` (HTTP+JSON REST + SSE streaming)
//! - `/admin/v1/a2a/*` (federated remote A2A agent management & stats)

use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chaski_auth::{Principal, SecurityManager};
use chaski_gateway_a2a::{
    A2aError, A2aGateway, A2aRpcRequest, A2aStreamEvent, PushNotificationConfig, RemoteA2aConfig,
    SendMessageParams,
};
use futures::stream;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;

#[derive(Clone)]
struct A2aState {
    gateway: Arc<A2aGateway>,
    security: Arc<SecurityManager>,
}

/// Builds the A2A `v1.0` and `/admin/v1/a2a/*` Axum router.
pub fn build_a2a_router(gateway: Arc<A2aGateway>, security: Arc<SecurityManager>) -> Router {
    let state = A2aState { gateway, security };

    let data_routes = Router::new()
        .route("/a2a", post(handle_rpc))
        .route("/a2a/v1/message:send", post(rest_send_message))
        .route("/a2a/v1/message:stream", post(rest_stream_message))
        .route("/a2a/v1/tasks", get(rest_list_tasks))
        .route(
            "/a2a/v1/tasks/{id_action}",
            get(rest_get_or_subscribe_task).post(rest_post_task_action),
        )
        .route(
            "/a2a/v1/tasks/{id}/pushNotificationConfig",
            get(rest_get_push_config).post(rest_set_push_config),
        )
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_a2a_auth_when_enforcing,
        ));

    let admin_routes = Router::new()
        .route(
            "/admin/v1/a2a/remotes",
            get(list_remotes).post(register_remote),
        )
        .route("/admin/v1/a2a/remotes/{name}", delete(unregister_remote))
        .route("/admin/v1/a2a/stats", get(gateway_stats))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_a2a_admin_when_enforcing,
        ));

    Router::new()
        .route("/.well-known/agent-card.json", get(get_agent_card))
        .merge(data_routes)
        .merge(admin_routes)
        .with_state(state)
}

async fn require_a2a_auth_when_enforcing(
    State(state): State<A2aState>,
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
        Ok(_) => next.run(req).await,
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

async fn require_a2a_admin_when_enforcing(
    State(state): State<A2aState>,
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
                "error": format!("admin role required for A2A admin endpoints (caller: {})", principal.subject),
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

async fn authenticate_a2a_caller(
    security: &SecurityManager,
    headers: &HeaderMap,
) -> Option<Principal> {
    let auth_hdr = headers.get("authorization").and_then(|v| v.to_str().ok());
    let mtls_hdr = headers
        .get("x-client-cert-subject")
        .and_then(|v| v.to_str().ok());
    if auth_hdr.is_none() && mtls_hdr.is_none() {
        return None;
    }
    security
        .authenticate(auth_hdr, mtls_hdr)
        .await
        .ok()
        .filter(|p| p.auth_method != "anonymous")
}

fn stamp_a2a_delegation(params: &mut SendMessageParams, caller: Option<&Principal>) {
    // Strip any untrusted caller-supplied identity/delegation metadata first.
    params
        .message
        .metadata
        .remove("chaski.authenticated_caller");
    params.message.metadata.remove("chaski.delegated_by");
    params.message.metadata.remove("chaski.caller_auth_method");
    if let Some(p) = caller {
        params.message.metadata.insert(
            "chaski.authenticated_caller".to_owned(),
            Value::String(p.subject.clone()),
        );
        params.message.metadata.insert(
            "chaski.delegated_by".to_owned(),
            Value::String(p.subject.clone()),
        );
        params.message.metadata.insert(
            "chaski.caller_auth_method".to_owned(),
            Value::String(p.auth_method.clone()),
        );
    }
}

fn base_url_from_headers(headers: &HeaderMap) -> String {
    let host = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("127.0.0.1:8080");
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("http");
    format!("{scheme}://{host}")
}

async fn get_agent_card(
    State(state): State<A2aState>,
    headers: HeaderMap,
) -> Json<serde_json::Value> {
    let base = base_url_from_headers(&headers);
    let card = state.gateway.agent_card(&base).await;
    Json(serde_json::to_value(card).unwrap_or_default())
}

async fn handle_rpc(
    State(state): State<A2aState>,
    headers: HeaderMap,
    Json(mut req): Json<A2aRpcRequest>,
) -> Response {
    let caller = authenticate_a2a_caller(&state.security, &headers).await;

    if matches!(
        req.method.as_str(),
        "message/stream" | "SendStreamingMessage"
    ) {
        let parsed: Result<SendMessageParams, _> =
            serde_json::from_value(req.params.unwrap_or_default());
        return match parsed {
            Ok(mut params) => {
                stamp_a2a_delegation(&mut params, caller.as_ref());
                match state.gateway.send_message(params).await {
                    Ok(task) => task_sse_response(task),
                    Err(e) => A2aHttpError(e).into_response(),
                }
            }
            Err(e) => A2aHttpError(A2aError::InvalidParams(e.to_string())).into_response(),
        };
    }

    if matches!(req.method.as_str(), "message/send" | "SendMessage")
        && let Some(raw_params) = req.params.take()
    {
        if let Ok(mut params) = serde_json::from_value::<SendMessageParams>(raw_params.clone()) {
            stamp_a2a_delegation(&mut params, caller.as_ref());
            req.params = serde_json::to_value(params).ok();
        } else {
            req.params = Some(raw_params);
        }
    }

    if matches!(req.method.as_str(), "tasks/subscribe" | "SubscribeToTask") {
        let task_id = req
            .params
            .as_ref()
            .and_then(|p| p.get("id").or_else(|| p.get("taskId")))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        return subscribe_sse_response(&state.gateway, task_id);
    }

    let resp = state.gateway.handle_rpc(req).await;
    Json(resp).into_response()
}

fn task_sse_response(task: chaski_gateway_a2a::A2aTask) -> Response {
    let evt = A2aStreamEvent {
        task_id: task.id.clone(),
        kind: "statusUpdate".to_owned(),
        r#final: false,
        task,
    };
    let data = serde_json::to_string(&evt).unwrap_or_default();
    let events: Vec<Result<SseEvent, Infallible>> =
        vec![Ok(SseEvent::default().event("statusUpdate").data(data))];
    Sse::new(stream::iter(events)).into_response()
}

fn subscribe_sse_response(gateway: &A2aGateway, task_id: String) -> Response {
    let rx = gateway.subscribe_events();
    let s = BroadcastStream::new(rx).filter_map(move |item| match item {
        Ok(evt) if task_id.is_empty() || evt.task_id == task_id => {
            let data = serde_json::to_string(&evt).unwrap_or_default();
            Some(Ok::<SseEvent, Infallible>(
                SseEvent::default().event(evt.kind).data(data),
            ))
        }
        _ => None,
    });
    Sse::new(s).keep_alive(KeepAlive::default()).into_response()
}

async fn rest_send_message(
    State(state): State<A2aState>,
    headers: HeaderMap,
    Json(mut params): Json<SendMessageParams>,
) -> Result<Json<Value>, A2aHttpError> {
    let caller = authenticate_a2a_caller(&state.security, &headers).await;
    stamp_a2a_delegation(&mut params, caller.as_ref());
    let task = state.gateway.send_message(params).await?;
    Ok(Json(serde_json::to_value(task).unwrap_or_default()))
}

async fn rest_stream_message(
    State(state): State<A2aState>,
    headers: HeaderMap,
    Json(mut params): Json<SendMessageParams>,
) -> Result<Response, A2aHttpError> {
    let caller = authenticate_a2a_caller(&state.security, &headers).await;
    stamp_a2a_delegation(&mut params, caller.as_ref());
    let task = state.gateway.send_message(params).await?;
    Ok(task_sse_response(task))
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    #[serde(default)]
    namespace: String,
}

async fn rest_list_tasks(State(state): State<A2aState>, Query(q): Query<ListQuery>) -> Json<Value> {
    let tasks = state.gateway.list_tasks(&q.namespace).await;
    Json(json!({ "tasks": tasks }))
}

async fn rest_get_or_subscribe_task(
    State(state): State<A2aState>,
    Path(id_action): Path<String>,
) -> Response {
    if let Some(id) = id_action.strip_suffix(":subscribe") {
        return subscribe_sse_response(&state.gateway, id.to_owned());
    }
    match state.gateway.get_task(&id_action).await {
        Ok(task) => Json(serde_json::to_value(task).unwrap_or_default()).into_response(),
        Err(e) => A2aHttpError(e).into_response(),
    }
}

#[derive(Debug, Default, Deserialize)]
struct CancelBody {
    #[serde(default)]
    reason: String,
}

async fn rest_post_task_action(
    State(state): State<A2aState>,
    Path(id_action): Path<String>,
    body: Option<Json<CancelBody>>,
) -> Result<Json<Value>, A2aHttpError> {
    let Some(id) = id_action.strip_suffix(":cancel") else {
        return Err(A2aHttpError(A2aError::MethodNotFound(format!(
            "unsupported task action '{id_action}'"
        ))));
    };
    let reason = body
        .map(|b| b.0.reason)
        .filter(|r| !r.is_empty())
        .unwrap_or_else(|| "canceled via A2A REST".to_owned());
    let task = state.gateway.cancel_task(id, &reason).await?;
    Ok(Json(serde_json::to_value(task).unwrap_or_default()))
}

async fn rest_set_push_config(
    State(state): State<A2aState>,
    Path(id): Path<String>,
    Json(config): Json<PushNotificationConfig>,
) -> Result<Json<Value>, A2aHttpError> {
    let saved = state
        .gateway
        .set_push_notification_config(&id, config)
        .await?;
    Ok(Json(serde_json::to_value(saved).unwrap_or_default()))
}

async fn rest_get_push_config(
    State(state): State<A2aState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, A2aHttpError> {
    let saved = state.gateway.get_push_notification_config(&id).await?;
    Ok(Json(serde_json::to_value(saved).unwrap_or_default()))
}

async fn list_remotes(State(state): State<A2aState>) -> Json<Value> {
    let remotes = state.gateway.list_remotes().await;
    Json(json!({ "remotes": remotes }))
}

async fn register_remote(
    State(state): State<A2aState>,
    Json(config): Json<RemoteA2aConfig>,
) -> Result<(StatusCode, Json<Value>), A2aHttpError> {
    let summary = state.gateway.register_remote_http(config).await?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(summary).unwrap_or_default()),
    ))
}

async fn unregister_remote(
    State(state): State<A2aState>,
    Path(name): Path<String>,
) -> Result<StatusCode, A2aHttpError> {
    if state.gateway.unregister_remote(&name).await {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(A2aHttpError(A2aError::TaskNotFound(format!(
            "remote A2A agent '{name}'"
        ))))
    }
}

async fn gateway_stats(State(state): State<A2aState>) -> Json<Value> {
    let snapshot = state.gateway.stats().await;
    Json(serde_json::to_value(snapshot).unwrap_or_default())
}

struct A2aHttpError(A2aError);

impl From<A2aError> for A2aHttpError {
    fn from(value: A2aError) -> Self {
        Self(value)
    }
}

impl IntoResponse for A2aHttpError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            A2aError::InvalidParams(_) | A2aError::SsrfBlocked(_) => StatusCode::BAD_REQUEST,
            A2aError::TaskNotFound(_) | A2aError::MethodNotFound(_) => StatusCode::NOT_FOUND,
            A2aError::UnsupportedOperation(_) => StatusCode::CONFLICT,
            A2aError::Remote { .. } => StatusCode::BAD_GATEWAY,
            A2aError::Agent(_) | A2aError::Broker(_) | A2aError::Json(_) => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        (status, Json(json!({ "error": self.0.to_string() }))).into_response()
    }
}
