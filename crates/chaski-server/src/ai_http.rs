//! OpenAI-compatible AI Gateway HTTP endpoints (`/ai/v1/*`) and Admin endpoints (`/admin/v1/ai/*`).

use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event as SseEvent, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_gateway_ai::{
    AiGateway, CallContext, ChatCompletionRequest, EmbeddingRequest, GatewayError, PriorityLane,
    TokenStormConfig,
};
use futures::stream;
use serde::Deserialize;

#[derive(Clone)]
struct AiState {
    gateway: Arc<AiGateway>,
}

/// Builds the OpenAI-compatible `/ai/v1/*` and `/admin/v1/ai/*` router.
pub fn build_ai_router(gateway: Arc<AiGateway>) -> Router {
    let state = AiState { gateway };

    Router::new()
        .route("/ai/v1/chat/completions", post(chat_completions))
        .route("/ai/v1/embeddings", post(embeddings))
        .route("/ai/v1/models", get(list_models))
        .route("/admin/v1/ai/stats", get(gateway_stats))
        .route("/admin/v1/ai/keys", get(list_keys).post(create_key))
        .route("/admin/v1/ai/burst", get(get_burst).post(configure_burst))
        .with_state(state)
}

fn extract_context(headers: &HeaderMap) -> CallContext {
    // Read exactly as the boundary reads it: a key it accepted must never pass here as "no key",
    // because that skips the budget, the model list and the namespace of the key.
    let virtual_key = crate::boundary::single_bearer(headers)
        .ok()
        .flatten()
        .filter(|k| k.starts_with("chk_") && !k.starts_with("chk_ak_"))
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
) -> Result<Response, AiHttpError> {
    let want_stream = req.stream;
    let ctx = extract_context(&headers);
    // Runs to the end even if the client disconnects: the provider bills the call either way, and
    // the spend must reach the budget of the key.
    let gateway = Arc::clone(&state.gateway);
    let resp = tokio::spawn(async move { gateway.chat_completion(ctx, req).await })
        .await
        .map_err(|e| GatewayError::Upstream(e.to_string()))??;

    if !want_stream {
        return Ok(Json(resp).into_response());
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
    Ok(Sse::new(stream::iter(events)).into_response())
}

async fn embeddings(
    State(state): State<AiState>,
    headers: HeaderMap,
    Json(req): Json<EmbeddingRequest>,
) -> Result<Json<serde_json::Value>, AiHttpError> {
    let ctx = extract_context(&headers);
    let gateway = Arc::clone(&state.gateway);
    let resp = tokio::spawn(async move { gateway.embeddings(ctx, req).await })
        .await
        .map_err(|e| GatewayError::Upstream(e.to_string()))??;
    Ok(Json(serde_json::to_value(resp).unwrap_or_default()))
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
    let keys = state.gateway.list_virtual_keys();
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
) -> Result<(StatusCode, Json<serde_json::Value>), Response> {
    let (raw_key, record) = state
        .gateway
        .create_virtual_key(
            body.agent_id,
            body.namespace,
            body.max_cost_usd_micros,
            body.rpm_limit,
            body.allowed_models,
        )
        .await
        .map_err(|e| crate::http::HttpError(e).into_response())?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({
            "key": raw_key,
            "record": record,
        })),
    ))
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
            GatewayError::CircuitOpen(_) | GatewayError::NotLeader => {
                StatusCode::SERVICE_UNAVAILABLE
            }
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
