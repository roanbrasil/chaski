//! Stream forks: `POST /admin/v1/streams/{ns}/{name}/forks` and `.../promote`.
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Extension, Json, Router};
use chaski_auth::Action;
use chaski_core::{Broker, ForkRequest, normalize_namespace};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::boundary::{Caller, auth_error_response};
use crate::http::HttpError;

/// Builds the fork router. Its handlers authorize themselves, because each touches two streams.
pub(crate) fn router(broker: Arc<Broker>) -> Router {
    Router::new()
        .route("/admin/v1/streams/{ns}/{name}/forks", post(fork))
        .route("/admin/v1/streams/{ns}/{name}/promote", post(promote))
        .with_state(broker)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ForkBody {
    name: String,
    at_sequence: Option<u64>,
    #[serde(default)]
    ttl_seconds: u32,
}

async fn fork(
    Extension(caller): Extension<Caller>,
    State(broker): State<Arc<Broker>>,
    Path((ns, name)): Path<(String, String)>,
    Json(body): Json<ForkBody>,
) -> Result<(StatusCode, Json<Value>), Response> {
    let ns = normalize_namespace(&ns);
    caller
        .check_history(&ns, &name)
        .await
        .map_err(|e| auth_error_response(&e))?;
    caller
        .check(Action::CreateStream, &ns, &body.name)
        .await
        .map_err(|e| auth_error_response(&e))?;
    let request = ForkRequest {
        name: body.name,
        at_sequence: body.at_sequence,
        ttl_seconds: body.ttl_seconds,
    };
    let fork = broker
        .fork_stream(&ns, &name, request)
        .await
        .map_err(|e| HttpError(e).into_response())?;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "stream_id": fork.meta.stream_id,
            "namespace": fork.meta.config.namespace,
            "name": fork.meta.config.name,
            "total_messages": fork.total_messages,
            "fork": fork.meta.fork,
        })),
    ))
}

async fn promote(
    Extension(caller): Extension<Caller>,
    State(broker): State<Arc<Broker>>,
    Path((ns, name)): Path<(String, String)>,
) -> Result<Json<Value>, Response> {
    let ns = normalize_namespace(&ns);
    caller
        .check_history(&ns, &name)
        .await
        .map_err(|e| auth_error_response(&e))?;
    let changes = broker
        .fork_changes(&ns, &name)
        .await
        .map_err(|e| HttpError(e).into_response())?;
    let source = changes.source.clone();
    // The caller must be allowed to publish each of these events to the source directly.
    caller
        .check_event_types(&source.namespace, &source.name, &changes.event_types)
        .await
        .map_err(|e| auth_error_response(&e))?;
    let last_sequence = changes.last_sequence;
    let done = broker
        .promote_fork(&ns, &name, changes)
        .await
        .map_err(|e| HttpError(e).into_response())?;
    Ok(Json(json!({
        "source": source,
        "promoted": done.promoted,
        "already_present": done.already_present,
        "fork_sequence": last_sequence,
    })))
}
