//! OpenAI-compatible AI Gateway HTTP endpoints (`/ai/v1/*`) and Admin endpoints (`/admin/v1/ai/*`).

use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event as SseEvent, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_auth::SecurityManager;
use chaski_gateway_ai::{
    AiGateway, CallContext, ChatCompletionRequest, EmbeddingRequest, GatewayError, PriorityLane,
    TokenStormConfig,
};
use futures::stream;
use serde::Deserialize;

#[derive(Clone)]
struct AiState {
    gateway: Arc<AiGateway>,
    security: Arc<SecurityManager>,
}

/// Builds the OpenAI-compatible `/ai/v1/*` and `/admin/v1/ai/*` router.
pub fn build_ai_router(gateway: Arc<AiGateway>, security: Arc<SecurityManager>) -> Router {
    let semantic_cache_routes =
        crate::semantic_cache_http::build_semantic_cache_router(Arc::clone(&security));
    let state = AiState { gateway, security };

    let admin_routes = Router::new()
        .route("/admin/v1/ai/stats", get(gateway_stats))
        .route("/admin/v1/ai/keys", get(list_keys).post(create_key))
        .route("/admin/v1/ai/burst", get(get_burst).post(configure_burst))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_ai_admin_when_enforcing,
        ));

    Router::new()
        .route("/ai/v1/chat/completions", post(chat_completions))
        .route("/ai/v1/embeddings", post(embeddings))
        .route("/ai/v1/models", get(list_models))
        .merge(admin_routes)
        .with_state(state)
        .merge(semantic_cache_routes)
}

async fn require_ai_admin_when_enforcing(
    State(state): State<AiState>,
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
            Json(serde_json::json!({
                "error": format!("admin role required for AI admin endpoints (caller: {})", principal.subject),
                "code": "forbidden"
            })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({
                "error": err.to_string(),
                "code": "unauthorized"
            })),
        )
            .into_response(),
    }
}

async fn resolve_call_context(
    state: &AiState,
    headers: &HeaderMap,
) -> Result<CallContext, Response> {
    let mut ctx = extract_context(headers);
    let auth_hdr = headers.get("authorization").and_then(|v| v.to_str().ok());
    let mtls_hdr = headers
        .get("x-client-cert-subject")
        .and_then(|v| v.to_str().ok());

    // First try authenticating as a Chaski SecurityManager principal (API key / JWT / mTLS).
    // If valid, derive `agent_id` from the verified principal and clear `virtual_key` so
    // `AiGateway` does not confuse a broker API key (`chk_...`) with a virtual key.
    if auth_hdr.is_some() || mtls_hdr.is_some() {
        match state.security.authenticate(auth_hdr, mtls_hdr).await {
            Ok(principal) if principal.auth_method != "anonymous" => {
                ctx.virtual_key = None;
                ctx.agent_id = principal.subject;
                return Ok(ctx);
            }
            Ok(_) => {}
            Err(err) => {
                // If it looks like an AI Gateway virtual key (`chk_...`), let `AiGateway`
                // validate it against its persisted virtual key store.
                if ctx.virtual_key.is_some() {
                    return Ok(ctx);
                }
                return Err((
                    StatusCode::UNAUTHORIZED,
                    Json(serde_json::json!({
                        "error": {
                            "message": err.to_string(),
                            "type": "authentication_error",
                        }
                    })),
                )
                    .into_response());
            }
        }
    }

    if state.security.is_enforcing() && ctx.virtual_key.is_none() {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({
                "error": {
                    "message": "authentication required (provide a Chaski API key or AI virtual key)",
                    "type": "authentication_error",
                }
            })),
        )
            .into_response());
    }
    Ok(ctx)
}

fn extract_context(headers: &HeaderMap) -> CallContext {
    let virtual_key = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| {
            s.strip_prefix("Bearer ")
                .or_else(|| s.strip_prefix("bearer "))
        })
        .filter(|k| k.starts_with("chk_"))
        .map(ToOwned::to_owned);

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
    let priority = headers
        .get("x-chaski-priority")
        .and_then(|v| v.to_str().ok())
        .map(PriorityLane::from_header)
        .unwrap_or_default();

    CallContext {
        virtual_key,
        agent_id,
        namespace,
        task_id,
        traceparent,
        priority,
    }
}

async fn chat_completions(
    State(state): State<AiState>,
    headers: HeaderMap,
    Json(req): Json<ChatCompletionRequest>,
) -> Response {
    let ctx = match resolve_call_context(&state, &headers).await {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let want_stream = req.stream;
    let resp = match state.gateway.chat_completion(ctx, req).await {
        Ok(r) => r,
        Err(err) => return AiHttpError(err).into_response(),
    };

    if !want_stream {
        return Json(resp).into_response();
    }

    // OpenAI SSE streaming chunk format (`data: {...}\n\n` followed by `data: [DONE]\n\n`).
    let content = resp
        .choices
        .first()
        .map(|c| c.message.content.clone())
        .unwrap_or_default();
    let chunk = serde_json::json!({
        "id": resp.id,
        "object": "chat.completion.chunk",
        "created": resp.created,
        "model": resp.model,
        "choices": [{
            "index": 0,
            "delta": { "role": "assistant", "content": content },
            "finish_reason": "stop"
        }],
        "usage": resp.usage,
    });
    let events: Vec<Result<SseEvent, Infallible>> = vec![
        Ok(SseEvent::default().data(chunk.to_string())),
        Ok(SseEvent::default().data("[DONE]")),
    ];
    Sse::new(stream::iter(events)).into_response()
}

async fn embeddings(
    State(state): State<AiState>,
    headers: HeaderMap,
    Json(req): Json<EmbeddingRequest>,
) -> Response {
    let ctx = match resolve_call_context(&state, &headers).await {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    match state.gateway.embeddings(ctx, req).await {
        Ok(resp) => Json(serde_json::to_value(resp).unwrap_or_default()).into_response(),
        Err(err) => AiHttpError(err).into_response(),
    }
}

async fn list_models(State(state): State<AiState>) -> Json<serde_json::Value> {
    let data: Vec<serde_json::Value> = state
        .gateway
        .list_models()
        .await
        .into_iter()
        .map(|id| {
            serde_json::json!({
                "id": id,
                "object": "model",
                "owned_by": "chaski-gateway",
            })
        })
        .collect();
    Json(serde_json::json!({ "object": "list", "data": data }))
}

async fn gateway_stats(State(state): State<AiState>) -> Json<serde_json::Value> {
    let snapshot = state.gateway.stats().await;
    Json(serde_json::to_value(snapshot).unwrap_or_default())
}

async fn get_burst(State(state): State<AiState>) -> Json<serde_json::Value> {
    let snap = state.gateway.token_storm_snapshot().await;
    Json(serde_json::to_value(snap).unwrap_or_default())
}

async fn configure_burst(
    State(state): State<AiState>,
    Json(cfg): Json<TokenStormConfig>,
) -> Json<serde_json::Value> {
    state.gateway.configure_token_storm(cfg).await;
    let snap = state.gateway.token_storm_snapshot().await;
    Json(serde_json::to_value(snap).unwrap_or_default())
}

async fn list_keys(State(state): State<AiState>) -> Json<serde_json::Value> {
    let keys = state.gateway.list_virtual_keys().await;
    Json(serde_json::json!({ "keys": keys }))
}

#[derive(Debug, Deserialize)]
struct CreateKeyBody {
    agent_id: String,
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    max_cost_usd_micros: u64,
    #[serde(default)]
    rpm_limit: u32,
    #[serde(default)]
    allowed_models: Vec<String>,
}

async fn create_key(
    State(state): State<AiState>,
    Json(body): Json<CreateKeyBody>,
) -> (StatusCode, Json<serde_json::Value>) {
    let (raw_key, record) = state
        .gateway
        .create_virtual_key(
            body.agent_id,
            body.namespace,
            body.max_cost_usd_micros,
            body.rpm_limit,
            body.allowed_models,
        )
        .await;
    (
        StatusCode::CREATED,
        Json(serde_json::json!({
            "key": raw_key,
            "record": record,
        })),
    )
}

struct AiHttpError(GatewayError);

impl From<GatewayError> for AiHttpError {
    fn from(err: GatewayError) -> Self {
        Self(err)
    }
}

impl IntoResponse for AiHttpError {
    fn into_response(self) -> Response {
        let status = match self.0 {
            GatewayError::UnauthorizedKey => StatusCode::UNAUTHORIZED,
            GatewayError::BudgetExceeded(_) => StatusCode::PAYMENT_REQUIRED,
            GatewayError::RateLimited(_) => StatusCode::TOO_MANY_REQUESTS,
            GatewayError::GuardrailBlocked { .. } | GatewayError::InvalidRequest(_) => {
                StatusCode::BAD_REQUEST
            }
            GatewayError::ProviderNotFound(_) => StatusCode::NOT_FOUND,
            GatewayError::CircuitOpen(_) => StatusCode::SERVICE_UNAVAILABLE,
            GatewayError::AllProvidersFailed { .. } | GatewayError::Upstream(_) => {
                StatusCode::BAD_GATEWAY
            }
        };
        (
            status,
            Json(serde_json::json!({
                "error": {
                    "message": self.0.to_string(),
                    "type": "chaski_gateway_error",
                }
            })),
        )
            .into_response()
    }
}
