//! Native A2A `v1.0` HTTP endpoints:
//! - `GET /.well-known/agent-card.json`
//! - `POST /a2a` (JSON-RPC 2.0 + SSE streaming)
//! - `/a2a/v1/*` (HTTP+JSON REST + SSE streaming)
//! - `/admin/v1/a2a/*` (federated remote A2A agent management & stats)

use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{Next, from_fn};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Extension, Json, Router};
use chaski_auth::{Action, SecurityManager};
use chaski_core::BrokerError;
use chaski_core::normalize_namespace;
use chaski_gateway_a2a::{
    A2aError, A2aGateway, A2aRpcRequest, A2aRpcResponse, A2aStreamEvent, A2aTask, A2aTaskState,
    PushNotificationConfig, RemoteA2aConfig, SendMessageParams,
};
use chaski_log::LogError;
use futures::stream;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::broadcast::Receiver;
use tokio::sync::broadcast::error::RecvError;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;

use crate::boundary::{Caller, auth_error_response, finish_request};

#[derive(Clone)]
struct A2aState {
    gateway: Arc<A2aGateway>,
    security: Arc<SecurityManager>,
}

type RequestCaller = Option<Extension<Caller>>;

impl A2aState {
    fn caller(&self, extension: RequestCaller) -> Caller {
        extension.map_or_else(
            || Caller::unverified(Arc::clone(&self.security)),
            |Extension(caller)| caller,
        )
    }

    /// Requires agent permissions in the namespace that owns `task_id`. A task of another tenant
    /// is reported exactly like one that does not exist.
    async fn check_task(&self, caller: &Caller, task_id: &str) -> Result<(), A2aError> {
        if let Some(ns) = self.gateway.task_namespace(task_id).await
            && check(caller, &ns).await.is_ok()
        {
            return Ok(());
        }
        Err(A2aError::TaskNotFound(task_id.to_owned()))
    }

    /// Runs a JSON-RPC method that names a task, once the caller may see that task.
    async fn task_rpc(&self, caller: &Caller, req: A2aRpcRequest) -> Response {
        let task_id = rpc_task_id(&req);
        if !task_id.is_empty()
            && let Err(err) = self.check_task(caller, &task_id).await
        {
            return rpc_response(req.id, Err(err));
        }
        Json(self.gateway.handle_rpc(req).await).into_response()
    }
}

async fn check(caller: &Caller, ns: &str) -> Result<(), Response> {
    caller
        .check(Action::ManageAgents, &normalize_namespace(ns), "agents")
        .await
        .map_err(|e| auth_error_response(&e))
}

/// Authorizes a message and drops the private-network opt-in unless an operator asked for it.
async fn prepare_message(
    state: &A2aState,
    caller: &Caller,
    mut params: SendMessageParams,
) -> Result<SendMessageParams, Response> {
    let namespace = match &params.message.task_id {
        Some(id) => state.gateway.task_namespace(id).await,
        None => None,
    };
    if namespace.is_some() {
        // The message continues a task, so the owner of that task decides.
        let id = params.message.task_id.as_deref().unwrap_or_default();
        state.check_task(caller, id).await.map_err(a2a_error)?;
    } else {
        check(caller, &params.target_namespace()).await?;
    }
    if let Some(push) = &mut params.push_notification_config {
        push.allow_private_urls &= caller.is_operator();
    }
    Ok(params)
}

/// Builds the A2A `v1.0` and `/admin/v1/a2a/*` Axum router.
pub fn build_a2a_router(gateway: Arc<A2aGateway>, security: Arc<SecurityManager>) -> Router {
    let state = A2aState { gateway, security };

    let rest = Router::new()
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
        .route_layer(from_fn(require_version));

    Router::new()
        .route("/.well-known/agent-card.json", get(get_agent_card))
        .route("/a2a", post(handle_rpc))
        .merge(rest)
        .route(
            "/admin/v1/a2a/remotes",
            get(list_remotes).post(register_remote),
        )
        .route("/admin/v1/a2a/remotes/{name}", delete(unregister_remote))
        .route("/admin/v1/a2a/stats", get(gateway_stats))
        .with_state(state)
        .layer(from_fn(finish_request))
}

/// Format of the answers on a stream or to a sent message.
#[derive(Clone)]
enum Wire {
    /// Version 1.0 over HTTP+JSON.
    Rest,
    /// Version 1.0 over JSON-RPC, with the ID of the request.
    Rpc(Option<Value>),
    /// The method names of earlier versions, which carry the task alone.
    Legacy,
}

impl Wire {
    fn event(&self, kind: &'static str, legacy: &A2aStreamEvent, payload: Value) -> SseEvent {
        let data = match self {
            Self::Rest => payload,
            Self::Rpc(id) => json!({ "jsonrpc": "2.0", "id": id, "result": payload }),
            Self::Legacy => serde_json::to_value(legacy).unwrap_or_default(),
        };
        SseEvent::default().event(kind).data(data.to_string())
    }

    fn snapshot(&self, task: A2aTask) -> SseEvent {
        let payload = json!({ "task": task });
        let kind = if matches!(self, Self::Legacy) {
            "statusUpdate"
        } else {
            "task"
        };
        self.event(kind, &stream_event(task), payload)
    }

    fn update(&self, event: &A2aStreamEvent) -> SseEvent {
        self.event("statusUpdate", event, event.stream_response())
    }
}

fn stream_event(task: A2aTask) -> A2aStreamEvent {
    A2aStreamEvent {
        task_id: task.id.clone(),
        kind: "statusUpdate".to_owned(),
        r#final: matches!(
            task.status.state,
            A2aTaskState::Completed
                | A2aTaskState::Failed
                | A2aTaskState::Canceled
                | A2aTaskState::Rejected
        ),
        task,
    }
}

/// Refuses a version this server does not speak. Without the header, any request is accepted.
fn check_version(headers: &HeaderMap) -> Result<(), A2aError> {
    match headers.get("a2a-version").map(|v| v.to_str()) {
        None | Some(Ok("" | "1.0" | "0.3")) => Ok(()),
        Some(version) => Err(A2aError::VersionNotSupported(format!(
            "{}, use 1.0 or 0.3",
            version.unwrap_or("unreadable")
        ))),
    }
}

async fn require_version(request: Request, next: Next) -> Response {
    match check_version(request.headers()) {
        Ok(()) => next.run(request).await,
        Err(err) => a2a_error(err),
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

fn rpc_task_id(req: &A2aRpcRequest) -> String {
    req.params
        .as_ref()
        .and_then(|p| p.get("id").or_else(|| p.get("taskId")))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

async fn handle_rpc(
    caller: RequestCaller,
    State(state): State<A2aState>,
    headers: HeaderMap,
    Json(req): Json<A2aRpcRequest>,
) -> Result<Response, Response> {
    if let Err(err) = check_version(&headers) {
        return Ok(rpc_response(req.id, Err(err)));
    }
    let caller = state.caller(caller);
    let wire = if req.method.contains('/') {
        Wire::Legacy
    } else {
        Wire::Rpc(req.id.clone())
    };
    match req.method.as_str() {
        method @ ("message/send" | "SendMessage" | "message/stream" | "SendStreamingMessage") => {
            let streaming = matches!(method, "message/stream" | "SendStreamingMessage");
            let params: SendMessageParams =
                match serde_json::from_value(req.params.clone().unwrap_or_default()) {
                    Ok(params) => params,
                    Err(e) => {
                        let err = A2aError::InvalidParams(e.to_string());
                        return Err(if streaming && matches!(wire, Wire::Legacy) {
                            A2aHttpError(err).into_response()
                        } else {
                            rpc_response(req.id, Err(err))
                        });
                    }
                };
            let params = prepare_message(&state, &caller, params).await?;
            if streaming {
                return match send_and_follow(&state, caller, params, wire.clone()).await {
                    Err(err) if matches!(wire, Wire::Rpc(_)) => Ok(rpc_response(req.id, Err(err))),
                    sent => sent.map_err(a2a_error),
                };
            }
            let sent = state.gateway.send_message(params).await;
            Ok(rpc_response(
                req.id,
                sent.and_then(|task| match wire {
                    Wire::Legacy => Ok(serde_json::to_value(task)?),
                    _ => Ok(json!({ "task": task })),
                }),
            ))
        }
        "tasks/subscribe" | "SubscribeToTask" => {
            match subscribe(&state, caller, rpc_task_id(&req), wire.clone()).await {
                Err(err) if matches!(wire, Wire::Rpc(_)) => Ok(rpc_response(req.id, Err(err))),
                stream => stream.map_err(a2a_error),
            }
        }
        "tasks/list" | "ListTasks" => {
            let ns = req
                .params
                .as_ref()
                .and_then(|p| p.get("contextId").or_else(|| p.get("namespace")))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let tasks = visible_tasks(&state, &caller, ns).await?;
            Ok(rpc_response(req.id, Ok(json!({ "tasks": tasks }))))
        }
        "tasks/pushNotificationConfig/set" | "SetTaskPushNotificationConfig" => {
            let mut req = req;
            if !caller.is_operator()
                && let Some(params) = &mut req.params
            {
                refuse_private_urls(params);
            }
            Ok(state.task_rpc(&caller, req).await)
        }
        _ => Ok(state.task_rpc(&caller, req).await),
    }
}

/// The push configuration may be nested or inline, so the opt-in is cleared in both places.
fn refuse_private_urls(params: &mut Value) {
    const NAMES: [&str; 2] = ["allow_private_urls", "allowPrivateUrls"];
    let clear = |value: &mut Value| {
        if let Some(object) = value.as_object_mut() {
            object.retain(|key, _| !NAMES.contains(&key.as_str()));
        }
    };
    clear(params);
    if let Some(nested) = params.get_mut("pushNotificationConfig") {
        clear(nested);
    }
}

fn rpc_response(id: Option<Value>, result: Result<Value, A2aError>) -> Response {
    Json(match result {
        Ok(value) => A2aRpcResponse::ok(id, value),
        Err(err) => A2aRpcResponse::err(id, err.jsonrpc_code(), err.to_string()),
    })
    .into_response()
}

/// Lists the tasks of `ns`. Listing every namespace is reserved for global administrators.
async fn visible_tasks(
    state: &A2aState,
    caller: &Caller,
    ns: &str,
) -> Result<Vec<A2aTask>, Response> {
    let global = ns.is_empty() && caller.is_operator();
    let ns = if global {
        String::new()
    } else {
        normalize_namespace(ns)
    };
    if !global {
        check(caller, &ns).await?;
    }
    Ok(state.gateway.list_tasks(&ns).await)
}

/// Sends a message and streams the task from its first state on.
async fn send_and_follow(
    state: &A2aState,
    caller: Caller,
    params: SendMessageParams,
    wire: Wire,
) -> Result<Response, A2aError> {
    // Subscribed first, so that no change between the two is lost.
    let events = state.gateway.subscribe_events();
    let task = state.gateway.send_message(params).await?;
    // Nothing more happens to a task without an agent, or here to one that another broker runs.
    let follow = task.metadata.contains_key("assignedAgentId")
        && state.gateway.task_namespace(&task.id).await.is_some();
    Ok(task_stream(state, caller, wire, events, task, follow))
}

/// Streams the changes of a task, starting with its current state.
async fn subscribe(
    state: &A2aState,
    caller: Caller,
    task_id: String,
    wire: Wire,
) -> Result<Response, A2aError> {
    let events = state.gateway.subscribe_events();
    if task_id.is_empty() {
        if !caller.is_operator() {
            return Err(A2aError::InvalidParams(
                "a task 'id' is required".to_owned(),
            ));
        }
        let every = BroadcastStream::new(events)
            .filter_map(move |item| Some(Ok::<_, Infallible>(wire.update(&item.ok()?))));
        let every = futures::StreamExt::take_while(every, move |_| {
            let caller = caller.clone();
            async move { caller.is_active().await }
        });
        return Ok(Sse::new(every)
            .keep_alive(KeepAlive::default())
            .into_response());
    }
    // The subscription outlives this check, so an ID that does not exist yet is refused.
    state.check_task(&caller, &task_id).await?;
    let task = state.gateway.get_task(&task_id).await?;
    if stream_event(task.clone()).r#final {
        return Err(A2aError::UnsupportedOperation(
            "the task is over, so nothing more will happen to it".to_owned(),
        ));
    }
    Ok(task_stream(state, caller, wire, events, task, true))
}

struct Follower {
    gateway: Arc<A2aGateway>,
    caller: Caller,
    events: Receiver<A2aStreamEvent>,
    task_id: String,
    /// Time of the last state sent.
    seen: i64,
    open: bool,
}

impl Follower {
    async fn next(&mut self) -> Option<A2aStreamEvent> {
        while self.open {
            let event = match self.events.recv().await {
                Ok(event) => event,
                // Some events were dropped, and the last of them may be among those.
                Err(RecvError::Lagged(_)) => {
                    stream_event(self.gateway.get_task(&self.task_id).await.ok()?)
                }
                Err(RecvError::Closed) => return None,
            };
            if event.task_id != self.task_id || event.task.status.timestamp_ns <= self.seen {
                continue;
            }
            if !self.caller.is_active().await {
                return None;
            }
            self.seen = event.task.status.timestamp_ns;
            self.open = !event.ends_stream();
            return Some(event);
        }
        None
    }
}

/// Sends `task` and, if `follow` is set, its changes until it ends or waits for input.
fn task_stream(
    state: &A2aState,
    caller: Caller,
    wire: Wire,
    events: Receiver<A2aStreamEvent>,
    task: A2aTask,
    follow: bool,
) -> Response {
    let follower = Follower {
        gateway: Arc::clone(&state.gateway),
        caller,
        events,
        task_id: task.id.clone(),
        seen: task.status.timestamp_ns,
        open: follow && !stream_event(task.clone()).r#final,
    };
    let first = stream::iter([Ok::<_, Infallible>(wire.snapshot(task))]);
    let rest = stream::unfold((follower, wire), |(mut follower, wire)| async move {
        let event = wire.update(&follower.next().await?);
        Some((Ok(event), (follower, wire)))
    });
    Sse::new(futures::StreamExt::chain(first, rest))
        .keep_alive(KeepAlive::default())
        .into_response()
}

async fn rest_send_message(
    caller: RequestCaller,
    State(state): State<A2aState>,
    Json(params): Json<SendMessageParams>,
) -> Result<Json<Value>, Response> {
    let params = prepare_message(&state, &state.caller(caller), params).await?;
    let task = state
        .gateway
        .send_message(params)
        .await
        .map_err(a2a_error)?;
    Ok(Json(json!({ "task": task })))
}

async fn rest_stream_message(
    caller: RequestCaller,
    State(state): State<A2aState>,
    Json(params): Json<SendMessageParams>,
) -> Result<Response, Response> {
    let caller = state.caller(caller);
    let params = prepare_message(&state, &caller, params).await?;
    send_and_follow(&state, caller, params, Wire::Rest)
        .await
        .map_err(a2a_error)
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    #[serde(default)]
    namespace: String,
}

async fn rest_list_tasks(
    caller: RequestCaller,
    State(state): State<A2aState>,
    Query(q): Query<ListQuery>,
) -> Result<Json<Value>, Response> {
    let tasks = visible_tasks(&state, &state.caller(caller), &q.namespace).await?;
    Ok(Json(json!({ "tasks": tasks })))
}

async fn rest_get_or_subscribe_task(
    caller: RequestCaller,
    State(state): State<A2aState>,
    Path(id_action): Path<String>,
) -> Result<Response, Response> {
    let caller = state.caller(caller);
    if let Some(id) = id_action.strip_suffix(":subscribe") {
        return subscribe(&state, caller, id.to_owned(), Wire::Rest)
            .await
            .map_err(a2a_error);
    }
    state
        .check_task(&caller, &id_action)
        .await
        .map_err(a2a_error)?;
    let task = state
        .gateway
        .get_task(&id_action)
        .await
        .map_err(a2a_error)?;
    Ok(Json(serde_json::to_value(task).unwrap_or_default()).into_response())
}

#[derive(Debug, Default, Deserialize)]
struct CancelBody {
    #[serde(default)]
    reason: String,
}

async fn rest_post_task_action(
    caller: RequestCaller,
    State(state): State<A2aState>,
    Path(id_action): Path<String>,
    body: Option<Json<CancelBody>>,
) -> Result<Json<Value>, Response> {
    let Some(id) = id_action.strip_suffix(":cancel") else {
        return Err(a2a_error(A2aError::MethodNotFound(format!(
            "unsupported task action '{id_action}'"
        ))));
    };
    state
        .check_task(&state.caller(caller), id)
        .await
        .map_err(a2a_error)?;
    let reason = body
        .map(|b| b.0.reason)
        .filter(|r| !r.is_empty())
        .unwrap_or_else(|| "canceled via A2A REST".to_owned());
    let task = state
        .gateway
        .cancel_task(id, &reason)
        .await
        .map_err(a2a_error)?;
    Ok(Json(serde_json::to_value(task).unwrap_or_default()))
}

async fn rest_set_push_config(
    caller: RequestCaller,
    State(state): State<A2aState>,
    Path(id): Path<String>,
    Json(mut config): Json<PushNotificationConfig>,
) -> Result<Json<Value>, Response> {
    let caller = state.caller(caller);
    state.check_task(&caller, &id).await.map_err(a2a_error)?;
    config.allow_private_urls &= caller.is_operator();
    let saved = state
        .gateway
        .set_push_notification_config(&id, config)
        .await
        .map_err(a2a_error)?;
    Ok(Json(serde_json::to_value(saved).unwrap_or_default()))
}

async fn rest_get_push_config(
    caller: RequestCaller,
    State(state): State<A2aState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Response> {
    state
        .check_task(&state.caller(caller), &id)
        .await
        .map_err(a2a_error)?;
    let saved = state
        .gateway
        .get_push_notification_config(&id)
        .map_err(a2a_error)?;
    Ok(Json(serde_json::to_value(saved).unwrap_or_default()))
}

async fn list_remotes(State(state): State<A2aState>) -> Json<Value> {
    let remotes = state.gateway.list_remotes();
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
    if state.gateway.unregister_remote(&name).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(A2aHttpError(A2aError::TaskNotFound(format!(
            "remote A2A agent '{name}'"
        ))))
    }
}

async fn gateway_stats(State(state): State<A2aState>) -> Json<Value> {
    let snapshot = state.gateway.stats();
    Json(serde_json::to_value(snapshot).unwrap_or_default())
}

struct A2aHttpError(A2aError);

fn a2a_error(err: A2aError) -> Response {
    A2aHttpError(err).into_response()
}

impl From<A2aError> for A2aHttpError {
    fn from(value: A2aError) -> Self {
        Self(value)
    }
}

/// Whether another member of the cluster, or a later attempt, can answer.
fn retryable(error: &A2aError) -> bool {
    let (A2aError::Broker(error) | A2aError::Agent(chaski_agents::AgentError::Broker(error))) =
        error
    else {
        return false;
    };
    matches!(
        error,
        BrokerError::ControlPlane(_)
            | BrokerError::Log(LogError::NotLeader { .. } | LogError::NoQuorum { .. })
    )
}

impl IntoResponse for A2aHttpError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            A2aError::InvalidParams(_)
            | A2aError::SsrfBlocked(_)
            | A2aError::VersionNotSupported(_) => StatusCode::BAD_REQUEST,
            A2aError::TaskNotFound(_) | A2aError::MethodNotFound(_) => StatusCode::NOT_FOUND,
            A2aError::UnsupportedOperation(_) => StatusCode::CONFLICT,
            A2aError::Remote { .. } => StatusCode::BAD_GATEWAY,
            error if retryable(error) => StatusCode::SERVICE_UNAVAILABLE,
            A2aError::Agent(_) | A2aError::Broker(_) | A2aError::Json(_) => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        // The error format of A2A 1.0, whose clients read the reason.
        let (name, reason) = match &self.0 {
            A2aError::TaskNotFound(_) => ("NOT_FOUND", "TASK_NOT_FOUND"),
            A2aError::MethodNotFound(_) => ("NOT_FOUND", "METHOD_NOT_FOUND"),
            A2aError::VersionNotSupported(_) => ("INVALID_ARGUMENT", "VERSION_NOT_SUPPORTED"),
            A2aError::UnsupportedOperation(_) => ("FAILED_PRECONDITION", "UNSUPPORTED_OPERATION"),
            A2aError::InvalidParams(_) | A2aError::SsrfBlocked(_) => {
                ("INVALID_ARGUMENT", "INVALID_PARAMS")
            }
            A2aError::Remote { .. } => ("UNAVAILABLE", "REMOTE_AGENT_FAILED"),
            error if retryable(error) => ("UNAVAILABLE", "NOT_READY"),
            A2aError::Agent(_) | A2aError::Broker(_) | A2aError::Json(_) => {
                ("INTERNAL", "INTERNAL_ERROR")
            }
        };
        let body = json!({ "error": {
            "code": status.as_u16(),
            "status": name,
            "message": self.0.to_string(),
            "details": [{
                "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                "reason": reason,
                "domain": "a2a-protocol.org",
            }],
        }});
        (status, Json(body)).into_response()
    }
}
