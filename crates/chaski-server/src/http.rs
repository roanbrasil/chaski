//! HTTP, SSE, WebSocket, and Admin REST endpoints (`axum`).

use std::collections::{BTreeSet, HashMap};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use chaski_auth::{
    Action, AuthError, AuthzRequest, PII_ENCRYPTED_HEADER, PII_FIELDS_HEADER, PII_SUBJECT_HEADER,
    SecurityManager, extract_pii_fields_from_json_schema, stamp_verified_sender,
};
use chaski_core::{
    Broker, BrokerError, CoalescingWindowEngine, EventPipeEngine, MessageSplitterEngine,
    REPAIR_ATTEMPT_HEADER, ReflectionGuard, StreamQuery, SubscriptionOptions, WireTapEngine,
    query_stream,
};
use chaski_log::StreamConfig;
use chaski_proto::v1::{CloudEventEnvelope, Delivery, StartPosition};
use chaski_schema::SchemaRegistry;
use futures::Stream;
use serde::{Deserialize, Serialize};

use crate::stream_access::Permit;
type AccessPermit = Option<axum::Extension<Permit>>;
use crate::connect_http::ConnectorEngine;
use crate::webhooks_http::OutboundWebhookEngine;

#[derive(Clone)]
struct AppState {
    broker: Arc<Broker>,
    schema_registry: Arc<SchemaRegistry>,
    security: Arc<SecurityManager>,
    extensions: Option<Extensions>,
    started_at: Instant,
}

#[derive(Clone)]
struct Extensions {
    pipes: Arc<EventPipeEngine>,
    windows: Arc<CoalescingWindowEngine>,
    reflection: Arc<ReflectionGuard>,
    webhooks: Arc<OutboundWebhookEngine>,
    connectors: Arc<ConnectorEngine>,
    wiretaps: Arc<WireTapEngine>,
    splitters: Arc<MessageSplitterEngine>,
}

/// Builds the `axum` HTTP/SSE/WebSocket/Admin router.
#[allow(clippy::too_many_arguments)]
pub fn build_router(
    broker: Arc<Broker>,
    schema_registry: Arc<SchemaRegistry>,
    security: Arc<SecurityManager>,
    pipes: Arc<EventPipeEngine>,
    windows: Arc<CoalescingWindowEngine>,
    reflection: Arc<ReflectionGuard>,
    webhooks: Arc<OutboundWebhookEngine>,
    connectors: Arc<ConnectorEngine>,
    wiretaps: Arc<WireTapEngine>,
    splitters: Arc<MessageSplitterEngine>,
) -> Router {
    broker_router(AppState {
        broker,
        schema_registry,
        security,
        extensions: Some(Extensions {
            pipes,
            windows,
            reflection,
            webhooks,
            connectors,
            wiretaps,
            splitters,
        }),
        started_at: Instant::now(),
    })
}

pub(crate) fn lightweight(
    broker: Arc<Broker>,
    schema_registry: Arc<SchemaRegistry>,
    security: Arc<SecurityManager>,
) -> Router {
    broker_router(AppState {
        broker,
        schema_registry,
        security,
        extensions: None,
        started_at: Instant::now(),
    })
}

fn broker_router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route(
            "/admin/v1/streams/{ns}/{name}/ack-receipt",
            get(ack_receipt),
        )
        .route("/admin/v1/overview", get(overview))
        .route("/admin/v1/streams", post(create_stream).get(list_streams))
        .route(
            "/admin/v1/streams/{ns}/{name}",
            get(get_stream).delete(delete_stream).patch(expand_stream),
        )
        .route(
            "/admin/v1/streams/{ns}/{name}/compact",
            post(compact_stream),
        )
        .route(
            "/admin/v1/streams/{ns}/{name}/consumers",
            get(list_consumer_groups).post(seek_group),
        )
        .route(
            "/v1/namespaces/{ns}/streams/{stream}/events",
            get(list_events).post(publish_event),
        )
        .route(
            "/v1/namespaces/{ns}/streams/{stream}/query",
            post(query_stream_events),
        )
        .route(
            "/v1/namespaces/{ns}/streams/{stream}/subscribe",
            get(subscribe_sse),
        )
        .route(
            "/ws/v1/namespaces/{ns}/streams/{stream}/subscribe",
            get(subscribe_ws),
        )
        .with_state(state)
}

async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    if state.broker.storage_ready().await {
        (StatusCode::OK, Json(serde_json::json!({"status": "ok"})))
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"status": "unavailable"})),
        )
    }
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(serde_json::json!({ "status": "ok" })))
}

async fn overview(State(state): State<AppState>) -> Result<Json<serde_json::Value>, HttpError> {
    let streams = state.broker.list_streams("").await?;
    let mut total_messages = 0u64;
    let mut total_bytes = 0u64;
    let mut namespaces = BTreeSet::new();
    for s in &streams {
        total_messages = total_messages.saturating_add(s.total_messages);
        total_bytes = total_bytes.saturating_add(s.total_bytes);
        namespaces.insert(s.meta.config.namespace.clone());
    }
    let subjects = state
        .schema_registry
        .list_subjects(false)
        .unwrap_or_default();

    Ok(Json(serde_json::json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
        "profile": if state.extensions.is_some() {"default"} else {"lightweight"},
        "uptime_secs": state.started_at.elapsed().as_secs(),
        "total_streams": streams.len(),
        "total_messages": total_messages,
        "total_bytes": total_bytes,
        "total_subjects": subjects.len(),
        "namespaces": namespaces.into_iter().collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
#[allow(clippy::struct_excessive_bools)] // Independent wire options in the HTTP contract.
struct CreateStreamBody {
    #[serde(default)]
    namespace: String,
    name: String,
    #[serde(default = "default_partitions")]
    partitions: u32,
    #[serde(default = "default_true")]
    schemaless: bool,
    #[serde(default)]
    compaction_enabled: bool,
    #[serde(default)]
    encrypted: bool,
    #[serde(default)]
    retention_max_age_ms: u64,
    #[serde(default)]
    retention_max_bytes: u64,
    #[serde(default)]
    sync_on_publish: bool,
    #[serde(default)]
    visibility_timeout_ms: u64,
}

const fn default_partitions() -> u32 {
    1
}

const fn default_true() -> bool {
    true
}

#[derive(Debug, Serialize)]
#[allow(clippy::struct_excessive_bools)] // Independent wire options in the HTTP contract.
struct StreamInfoJson {
    stream_id: String,
    encrypted: bool,
    namespace: String,
    name: String,
    partitions: u32,
    schemaless: bool,
    retention_max_age_ms: u64,
    retention_max_bytes: u64,
    compaction_enabled: bool,
    sync_on_publish: bool,
    total_messages: u64,
    total_bytes: u64,
    created_at_ns: i64,
}

async fn create_stream(
    State(state): State<AppState>,
    Json(body): Json<CreateStreamBody>,
) -> Result<(StatusCode, Json<StreamInfoJson>), HttpError> {
    let mut cfg = StreamConfig::new(body.namespace, body.name);
    cfg.partitions = body.partitions;
    cfg.visibility_timeout_ms = body.visibility_timeout_ms;
    cfg.schemaless = body.schemaless;
    cfg.encrypted = body.encrypted;
    cfg.compaction_enabled = body.compaction_enabled;
    cfg.retention_max_age_ms = body.retention_max_age_ms;
    cfg.retention_max_bytes = body.retention_max_bytes;
    if body.sync_on_publish {
        cfg.fsync_policy = chaski_log::FsyncPolicy::Always;
    }

    let summary = state.broker.create_stream_replicated(cfg).await?;
    Ok((
        StatusCode::CREATED,
        Json(StreamInfoJson {
            stream_id: summary.meta.stream_id,
            encrypted: summary.meta.config.encrypted,
            namespace: summary.meta.config.namespace,
            name: summary.meta.config.name,
            partitions: summary.meta.config.partitions,
            schemaless: summary.meta.config.schemaless,
            retention_max_age_ms: summary.meta.config.retention_max_age_ms,
            retention_max_bytes: summary.meta.config.retention_max_bytes,
            compaction_enabled: summary.meta.config.compaction_enabled,
            sync_on_publish: matches!(
                summary.meta.config.fsync_policy,
                chaski_log::FsyncPolicy::Always
            ),
            total_messages: summary.total_messages,
            total_bytes: summary.total_bytes,
            created_at_ns: summary.meta.created_at_ns,
        }),
    ))
}

#[derive(Debug, Deserialize)]
struct NamespaceQuery {
    #[serde(default)]
    namespace: String,
}

async fn list_streams(
    State(state): State<AppState>,
    Query(q): Query<NamespaceQuery>,
) -> Result<Json<Vec<StreamInfoJson>>, HttpError> {
    let streams = state.broker.list_streams(&q.namespace).await?;
    let out = streams
        .into_iter()
        .map(|s| StreamInfoJson {
            stream_id: s.meta.stream_id,
            encrypted: s.meta.config.encrypted,
            namespace: s.meta.config.namespace,
            name: s.meta.config.name,
            partitions: s.meta.config.partitions,
            schemaless: s.meta.config.schemaless,
            retention_max_age_ms: s.meta.config.retention_max_age_ms,
            retention_max_bytes: s.meta.config.retention_max_bytes,
            compaction_enabled: s.meta.config.compaction_enabled,
            sync_on_publish: matches!(s.meta.config.fsync_policy, chaski_log::FsyncPolicy::Always),
            total_messages: s.total_messages,
            total_bytes: s.total_bytes,
            created_at_ns: s.meta.created_at_ns,
        })
        .collect();
    Ok(Json(out))
}

async fn get_stream(
    State(state): State<AppState>,
    Path((ns, name)): Path<(String, String)>,
) -> Result<Json<StreamInfoJson>, HttpError> {
    let s = state.broker.get_stream(&ns, &name).await?;
    Ok(Json(StreamInfoJson {
        stream_id: s.meta.stream_id,
        encrypted: s.meta.config.encrypted,
        namespace: s.meta.config.namespace,
        name: s.meta.config.name,
        partitions: s.meta.config.partitions,
        schemaless: s.meta.config.schemaless,
        retention_max_age_ms: s.meta.config.retention_max_age_ms,
        retention_max_bytes: s.meta.config.retention_max_bytes,
        compaction_enabled: s.meta.config.compaction_enabled,
        sync_on_publish: matches!(s.meta.config.fsync_policy, chaski_log::FsyncPolicy::Always),
        total_messages: s.total_messages,
        total_bytes: s.total_bytes,
        created_at_ns: s.meta.created_at_ns,
    }))
}

async fn delete_stream(
    State(state): State<AppState>,
    Path((ns, name)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, HttpError> {
    let deleted = state.broker.delete_stream(&ns, &name).await?;
    Ok(Json(serde_json::json!({ "deleted": deleted })))
}

async fn compact_stream(
    State(state): State<AppState>,
    Path((ns, name)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, HttpError> {
    let compaction = state.broker.compact_stream(&ns, &name).await?;
    Ok(Json(serde_json::json!({
        "records_removed": compaction.records_removed,
        "bytes_reclaimed": compaction.bytes_reclaimed,
    })))
}

#[derive(Deserialize)]
struct ExpandBody {
    partitions: u32,
}

async fn expand_stream(
    State(state): State<AppState>,
    Path((ns, name)): Path<(String, String)>,
    Json(body): Json<ExpandBody>,
) -> Result<StatusCode, HttpError> {
    state
        .broker
        .expand_partitions(&ns, &name, body.partitions)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct SeekBody {
    partition: u32,
    #[serde(flatten)]
    position: SubscribeQuery,
}

async fn seek_group(
    State(state): State<AppState>,
    Path((ns, name)): Path<(String, String)>,
    Json(body): Json<SeekBody>,
) -> Result<Json<serde_json::Value>, HttpError> {
    if !matches!(
        body.position.from.as_str(),
        "earliest" | "latest" | "sequence" | "timestamp"
    ) || (body.position.from == "sequence" && body.position.sequence == 0)
        || (body.position.from == "timestamp" && body.position.timestamp_ns <= 0)
    {
        return Err(HttpError(BrokerError::InvalidArgument(
            "expected earliest, latest, sequence or timestamp with a valid position".into(),
        )));
    }
    let opts = query_to_opts(ns, name, body.position);
    let next = state.broker.seek_group(&opts, body.partition).await?;
    Ok(Json(serde_json::json!({"next_sequence":next})))
}

async fn list_consumer_groups(
    State(state): State<AppState>,
    Path((ns, name)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, HttpError> {
    let ends = state.broker.end_offsets(&ns, &name).await?;
    let groups = state.broker.list_consumer_groups(&ns, &name)?;
    let json_groups: Vec<serde_json::Value> = groups
        .into_iter()
        .map(|g| {
            let lag: std::collections::BTreeMap<_, _> = ends
                .iter()
                .map(|(p, end)| {
                    (
                        *p,
                        end.saturating_sub(g.committed_offsets.get(p).copied().unwrap_or_default()),
                    )
                })
                .collect();
            serde_json::json!({
                "lag_by_partition":lag,
                "end_offsets":ends,
                "namespace": g.namespace,
                "stream": g.stream,
                "group": g.group,
                "committed_offsets": g.committed_offsets,
                "in_flight_count": g.in_flight_count,
            })
        })
        .collect();
    Ok(Json(serde_json::json!({ "groups": json_groups })))
}

#[derive(Debug, Deserialize)]
struct PublishEventBody {
    #[serde(default)]
    id: String,
    #[serde(default)]
    source: String,
    #[serde(default, rename = "type", alias = "event_type")]
    event_type: String,
    #[serde(default)]
    partition_key: String,
    #[serde(default)]
    task_id: String,
    #[serde(default)]
    correlation_id: String,
    #[serde(default)]
    causation_id: String,
    #[serde(default)]
    traceparent: String,
    #[serde(default)]
    headers: HashMap<String, String>,
    payload: serde_json::Value,
}

async fn inspect_dataplane_payload(
    security: &SecurityManager,
    stream: &str,
    raw_payload: &[u8],
) -> Result<(Vec<u8>, bool), Response> {
    security
        .inspect_event_payload(stream, raw_payload)
        .await
        .map(|scan| (scan.payload, scan.redacted))
        .map_err(|violation| {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(serde_json::json!({
                    "error": violation.to_string(),
                    "guardrail": "blocked",
                })),
            )
                .into_response()
        })
}

#[allow(clippy::too_many_lines)]
async fn publish_event(
    permit: AccessPermit,
    State(state): State<AppState>,
    Path((ns, stream)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<PublishEventBody>,
) -> Result<(StatusCode, Json<serde_json::Value>), Response> {
    let auth_hdr = headers.get("authorization").and_then(|v| v.to_str().ok());
    let mtls_hdr = headers
        .get("x-client-cert-subject")
        .and_then(|v| v.to_str().ok());

    let principal = if let Some(p) = &permit {
        if !p.producer(&ns, &stream) {
            return Err(StatusCode::FORBIDDEN.into_response());
        }
        p.principal()
    } else {
        state
            .security
            .authenticate(auth_hdr, mtls_hdr)
            .await
            .map_err(|e| auth_err_to_response(&e))?
    };

    state
        .security
        .authorize_publish(&principal, &ns, &stream, &body.event_type)
        .await
        .map_err(|e| auth_err_to_response(&e))?;

    let raw_payload_bytes = serde_json::to_vec(&body.payload)
        .map_err(|e| HttpError(BrokerError::InvalidArgument(e.to_string())).into_response())?;
    let (payload_bytes, secrets_redacted) =
        inspect_dataplane_payload(&state.security, &stream, &raw_payload_bytes).await?;

    let traceparent = if body.traceparent.is_empty() {
        headers
            .get("traceparent")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned()
    } else {
        body.traceparent
    };

    let mut env_headers = body.headers;
    if secrets_redacted {
        env_headers.insert("x-chaski-secrets-redacted".to_owned(), "true".to_owned());
    }
    if !env_headers.contains_key(REPAIR_ATTEMPT_HEADER)
        && let Some(val) = headers
            .get(REPAIR_ATTEMPT_HEADER)
            .and_then(|v| v.to_str().ok())
    {
        env_headers.insert(REPAIR_ATTEMPT_HEADER.to_owned(), val.to_owned());
    }

    let mut env = CloudEventEnvelope {
        id: body.id,
        source: body.source,
        event_type: body.event_type,
        datacontenttype: "application/json".to_owned(),
        partition_key: body.partition_key,
        task_id: body.task_id,
        correlation_id: body.correlation_id,
        causation_id: body.causation_id,
        traceparent,
        headers: env_headers,
        payload: Bytes::from(payload_bytes),
        ..Default::default()
    };

    if principal.auth_method != "anonymous" {
        stamp_verified_sender(&mut env, &principal);
    }

    if let Err(err) = state
        .security
        .verify_event_provenance(&ns, &stream, &mut env)
        .await
    {
        return Err((
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "error": err.to_string(),
                "provenance": "rejected",
            })),
        )
            .into_response());
    }

    // Automatic PII field-level AES-256-GCM envelope encryption (LGPD/GDPR crypto-shredding)
    let mut pii_fields = resolve_schema_pii_fields(&state.schema_registry, &ns, &stream);
    if let Some(extra) = env.headers.get(PII_FIELDS_HEADER) {
        for f in extra.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            if !pii_fields.iter().any(|existing| existing == f) {
                pii_fields.push(f.to_owned());
            }
        }
    }
    if let Some(hdr_extra) = headers.get(PII_FIELDS_HEADER).and_then(|v| v.to_str().ok()) {
        for f in hdr_extra
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !pii_fields.iter().any(|existing| existing == f) {
                pii_fields.push(f.to_owned());
            }
        }
    }
    if !pii_fields.is_empty() {
        let subject = env
            .headers
            .get(PII_SUBJECT_HEADER)
            .cloned()
            .or_else(|| {
                headers
                    .get(PII_SUBJECT_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned)
            })
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| env.partition_key.clone());
        if !subject.trim().is_empty()
            && let Ok(mut json_val) = serde_json::from_slice::<serde_json::Value>(&env.payload)
        {
            match state
                .security
                .privacy()
                .encrypt_pii_fields(&subject, &mut json_val, &pii_fields)
                .await
            {
                Ok(count) if count > 0 => {
                    if let Ok(enc_bytes) = serde_json::to_vec(&json_val) {
                        env.payload = Bytes::from(enc_bytes);
                        env.headers
                            .insert(PII_ENCRYPTED_HEADER.to_owned(), "true".to_owned());
                        env.headers.insert(PII_SUBJECT_HEADER.to_owned(), subject);
                    }
                }
                Ok(_) => {}
                Err(err) => {
                    return Err((
                        StatusCode::GONE,
                        Json(serde_json::json!({
                            "error": err.to_string(),
                            "privacy": "blocked",
                        })),
                    )
                        .into_response());
                }
            }
        }
    }

    if permit.as_ref().is_some_and(|p| !p.valid()) {
        return Err(StatusCode::FORBIDDEN.into_response());
    }
    if let Ok(meta) = state.broker.stream_metadata(&ns, &stream)
        && meta.config.encrypted
    {
        chaski_core::validate_sealed(&mut env, &meta.stream_id)
            .map_err(|err| HttpError(err).into_response())?;
    }
    let result = {
        let _slot = state.broker.admit_publish().await.map_err(|_| {
            (
                StatusCode::TOO_MANY_REQUESTS,
                Json(serde_json::json!({"error":"publish capacity reached"})),
            )
                .into_response()
        })?;
        state.broker.publish(&ns, &stream, env.clone()).await
    };
    let out = match result {
        Ok(out) => out,
        Err(BrokerError::SchemaValidation(msg)) => {
            let expected_schema = resolve_expected_schema(&state.schema_registry, &ns, &stream);
            if let Some(ext) = &state.extensions
                && let Ok(Some(outcome)) = ext
                    .reflection
                    .handle_validation_failure(&ns, &stream, &env, &msg, expected_schema)
                    .await
            {
                return Err((
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(serde_json::json!({
                        "error": msg,
                        "reflection": outcome,
                    })),
                )
                    .into_response());
            }
            return Err(HttpError(BrokerError::SchemaValidation(msg)).into_response());
        }
        Err(e) => return Err(HttpError(e).into_response()),
    };
    if !out.deduplicated
        && let Some(ext) = &state.extensions
    {
        let mut routed_env = env;
        routed_env.id.clone_from(&out.message_id);
        let _ = ext.pipes.route_event(&ns, &stream, &routed_env).await;
        let _ = ext.windows.ingest_event(&ns, &stream, &routed_env).await;
        ext.webhooks.dispatch_event(&ns, &stream, &routed_env).await;
        ext.connectors.on_event(&ns, &stream, &routed_env).await;
        ext.wiretaps.tap_event(&ns, &stream, &routed_env).await;
        ext.splitters.split_event(&ns, &stream, &routed_env).await;
    }
    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "message_id": out.message_id,
            "partition": out.partition,
            "sequence": out.sequence,
            "timestamp_ns": out.timestamp_ns,
            "deduplicated": out.deduplicated,
        })),
    ))
}

fn resolve_expected_schema(
    registry: &SchemaRegistry,
    ns: &str,
    stream: &str,
) -> Option<serde_json::Value> {
    let ns_subject = format!("{ns}/{stream}-value");
    let plain_subject = format!("{stream}-value");
    let registered = registry
        .get_latest(&ns_subject)
        .or_else(|_| registry.get_latest(&plain_subject))
        .ok()?;
    serde_json::from_str::<serde_json::Value>(&registered.schema)
        .ok()
        .or(Some(serde_json::Value::String(registered.schema)))
}

pub(crate) fn resolve_schema_pii_fields(
    registry: &SchemaRegistry,
    ns: &str,
    stream: &str,
) -> Vec<String> {
    let ns_subject = format!("{ns}/{stream}-value");
    let plain_subject = format!("{stream}-value");
    let Ok(registered) = registry
        .get_latest(&ns_subject)
        .or_else(|_| registry.get_latest(&plain_subject))
    else {
        return Vec::new();
    };
    extract_pii_fields_from_json_schema(&registered.schema)
}

async fn query_stream_events(
    State(state): State<AppState>,
    Path((ns, stream)): Path<(String, String)>,
    Json(query): Json<StreamQuery>,
) -> Result<Json<serde_json::Value>, HttpError> {
    let res = query_stream(&state.broker, &ns, &stream, &query).await?;
    Ok(Json(serde_json::to_value(res).unwrap_or_default()))
}

fn auth_err_to_response(err: &AuthError) -> Response {
    let status = match err {
        AuthError::Unauthenticated(_) | AuthError::InvalidCredential(_) | AuthError::Expired(_) => {
            StatusCode::UNAUTHORIZED
        }
        AuthError::Forbidden(_) | AuthError::NamespaceViolation { .. } => StatusCode::FORBIDDEN,
        AuthError::AuditUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (
        status,
        Json(serde_json::json!({ "error": err.to_string() })),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
struct SubscribeQuery {
    #[serde(default)]
    group: String,
    #[serde(default)]
    from: String,
    #[serde(default)]
    sequence: u64,
    #[serde(default)]
    timestamp_ns: i64,
}

fn query_to_opts(ns: String, stream: String, q: SubscribeQuery) -> SubscriptionOptions {
    let start_position = match q.from.as_str() {
        "timestamp" => StartPosition::Timestamp,
        "latest" => StartPosition::Latest,
        "sequence" => StartPosition::Sequence,
        _ => StartPosition::Earliest,
    };
    SubscriptionOptions {
        namespace: ns,
        stream,
        consumer_group: q.group,
        consumer_id: String::new(),
        start_position,
        start_sequence: q.sequence,
        start_timestamp_ns: q.timestamp_ns,
        max_in_flight: 64,
        visibility_timeout_ms: 0,
        max_deliveries: 0,
    }
}

#[derive(Debug, Deserialize)]
struct ListEventsQuery {
    #[serde(default = "default_from_seq")]
    from_sequence: u64,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    decrypt_pii: bool,
}

const fn default_from_seq() -> u64 {
    1
}

const fn default_limit() -> usize {
    100
}

async fn list_events(
    permit: AccessPermit,
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((ns, stream)): Path<(String, String)>,
    Query(q): Query<ListEventsQuery>,
) -> Result<Json<serde_json::Value>, Response> {
    if permit
        .as_ref()
        .is_some_and(|p| !p.history(&ns, &stream) || q.decrypt_pii)
    {
        return Err(StatusCode::FORBIDDEN.into_response());
    }
    if state.security.is_enforcing() {
        let auth_header = headers.get("authorization").and_then(|v| v.to_str().ok());
        let mtls_subject = headers
            .get("x-client-cert-subject")
            .and_then(|v| v.to_str().ok());
        let principal = state
            .security
            .authenticate(auth_header, mtls_subject)
            .await
            .map_err(|err| {
                (
                    StatusCode::UNAUTHORIZED,
                    Json(serde_json::json!({ "error": err.to_string() })),
                )
                    .into_response()
            })?;
        state
            .security
            .authorize(
                &principal,
                &AuthzRequest {
                    action: Action::Subscribe,
                    namespace: &ns,
                    stream: &stream,
                    event_type: "*",
                },
            )
            .await
            .map_err(|err| {
                (
                    StatusCode::FORBIDDEN,
                    Json(serde_json::json!({ "error": err.to_string() })),
                )
                    .into_response()
            })?;
    }
    let deliveries = state
        .broker
        .read_events(&ns, &stream, q.from_sequence, q.limit)
        .await
        .map_err(|err| HttpError(err).into_response())?;
    let mut events: Vec<serde_json::Value> = deliveries.iter().map(delivery_to_json).collect();
    if q.decrypt_pii {
        let privacy = state.security.privacy();
        for ev in &mut events {
            if let Some(payload) = ev.get_mut("payload") {
                let _ = privacy.decrypt_pii_fields(payload).await;
            }
        }
    }
    Ok(Json(serde_json::json!({ "events": events })))
}

fn delivery_to_json(d: &Delivery) -> serde_json::Value {
    let env = d.event.as_ref();
    let payload_val = env.map_or(serde_json::Value::Null, |e| {
        serde_json::from_slice::<serde_json::Value>(&e.payload).unwrap_or_else(|_| {
            serde_json::Value::String(String::from_utf8_lossy(&e.payload).into_owned())
        })
    });
    let pii_fields: Vec<&str> = env
        .and_then(|e| e.headers.get("x-chaski-pii-fields"))
        .map(|s| s.split(',').filter(|f| !f.is_empty()).collect())
        .unwrap_or_default();
    serde_json::json!({
        "delivery_id": d.delivery_id,
        "namespace": d.namespace,
        "stream": d.stream,
        "partition": d.partition,
        "sequence": d.sequence,
        "delivery_attempt": d.delivery_attempt,
        "id": env.map(|e| e.id.as_str()).unwrap_or_default(),
        "type": env.map(|e| e.event_type.as_str()).unwrap_or_default(),
        "source": env.map(|e| e.source.as_str()).unwrap_or_default(),
        "partition_key": env.map(|e| e.partition_key.as_str()).unwrap_or_default(),
        "schema_id": env.map_or(0, |e| e.schema_id),
        "task_id": env.map(|e| e.task_id.as_str()).unwrap_or_default(),
        "correlation_id": env.map(|e| e.correlation_id.as_str()).unwrap_or_default(),
        "causation_id": env.map(|e| e.causation_id.as_str()).unwrap_or_default(),
        "capability": env.map(|e| e.capability.as_str()).unwrap_or_default(),
        "hop_count": env.map_or(0, |e| e.hop_count),
        "time_ns": env.map_or(0, |e| e.time_ns),
        "headers": env.map(|e| &e.headers),
        "pii_fields": pii_fields,
        "payload": payload_val,
    })
}

async fn subscribe_sse(
    permit: AccessPermit,
    State(state): State<AppState>,
    Path((ns, stream)): Path<(String, String)>,
    Query(q): Query<SubscribeQuery>,
) -> Result<Sse<impl Stream<Item = Result<SseEvent, Infallible>>>, Response> {
    use futures::StreamExt;
    use tokio_stream::wrappers::ReceiverStream;

    if permit
        .as_ref()
        .is_some_and(|p| !p.consumer(&ns, &stream, &q.group))
    {
        return Err(StatusCode::FORBIDDEN.into_response());
    }
    let rx = state
        .broker
        .subscribe(query_to_opts(ns, stream, q))
        .await
        .map_err(|err| HttpError(err).into_response())?;
    let stream = ReceiverStream::new(rx)
        .take_while(move |_| std::future::ready(permit.as_ref().is_none_or(|p| p.valid())))
        .map(|delivery| {
            let data = delivery_to_json(&delivery).to_string();
            Ok(SseEvent::default().event("message").data(data))
        });

    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

async fn subscribe_ws(
    permit: AccessPermit,
    State(state): State<AppState>,
    Path((ns, stream)): Path<(String, String)>,
    Query(q): Query<SubscribeQuery>,
    ws: WebSocketUpgrade,
) -> Result<Response, Response> {
    if permit
        .as_ref()
        .is_some_and(|p| !p.consumer(&ns, &stream, &q.group))
    {
        return Err(StatusCode::FORBIDDEN.into_response());
    }
    let rx = state
        .broker
        .subscribe(query_to_opts(ns, stream, q))
        .await
        .map_err(|err| HttpError(err).into_response())?;
    Ok(ws.on_upgrade(move |socket| handle_ws(socket, rx, permit)))
}

async fn handle_ws(
    mut socket: WebSocket,
    mut rx: tokio::sync::mpsc::Receiver<Delivery>,
    permit: AccessPermit,
) {
    while let Some(delivery) = rx.recv().await {
        if permit.as_ref().is_some_and(|p| !p.valid()) {
            break;
        }
        let text = delivery_to_json(&delivery).to_string();
        if socket.send(WsMessage::Text(text.into())).await.is_err() {
            break;
        }
    }
}

struct HttpError(BrokerError);

impl From<BrokerError> for HttpError {
    fn from(value: BrokerError) -> Self {
        Self(value)
    }
}

impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        let status = match self.0 {
            BrokerError::StreamNotFound { .. } | BrokerError::DeliveryNotFound(_) => {
                StatusCode::NOT_FOUND
            }
            BrokerError::StreamAlreadyExists { .. } | BrokerError::IdempotencyConflict { .. } => {
                StatusCode::CONFLICT
            }
            BrokerError::InvalidArgument(_) => StatusCode::BAD_REQUEST,
            BrokerError::SchemaValidation(_) => StatusCode::UNPROCESSABLE_ENTITY,
            BrokerError::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
            // A follower or a leader without a majority is a retryable condition, not a fault.
            BrokerError::Log(
                chaski_log::LogError::NotLeader { .. } | chaski_log::LogError::NoQuorum { .. },
            ) => StatusCode::SERVICE_UNAVAILABLE,
            BrokerError::Log(_) | BrokerError::Decode(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (
            status,
            Json(serde_json::json!({ "error": self.0.to_string() })),
        )
            .into_response()
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiptLookup {
    stream_id: String,
    group: String,
    partition: u32,
    sequence: u64,
}

async fn ack_receipt(
    State(state): State<AppState>,
    Path((ns, name)): Path<(String, String)>,
    Query(q): Query<ReceiptLookup>,
) -> Result<Json<serde_json::Value>, HttpError> {
    let stream = state.broker.stream_metadata(&ns, &name)?;
    if q.stream_id != stream.stream_id
        || q.group.is_empty()
        || q.sequence == 0
        || q.partition >= stream.config.partitions
    {
        return Err(HttpError(BrokerError::InvalidArgument(
            "invalid ACK position or stream incarnation".into(),
        )));
    }
    let receipt = state
        .broker
        .ack_receipt(&stream.stream_id, &q.group, q.partition, q.sequence)?;
    Ok(Json(serde_json::json!({"receipt":receipt})))
}

#[cfg(test)]
mod quorum_status_tests {
    use super::*;
    use chaski_log::LogError;

    #[test]
    fn a_missing_majority_or_leader_is_a_retryable_503_and_other_log_errors_stay_500() {
        let status = |e: LogError| HttpError(BrokerError::Log(e)).into_response().status();
        assert_eq!(
            status(LogError::NoQuorum { acks: 1, needed: 2 }),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            status(LogError::NotLeader { leader_id: Some(2) }),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            status(LogError::Meta("disk".into())),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }
}
