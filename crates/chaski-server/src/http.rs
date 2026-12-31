//! HTTP, SSE, WebSocket, and Admin REST endpoints (`axum`).

use std::collections::{BTreeSet, HashMap};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use chaski_auth::{
    IngestError, PII_FIELDS_HEADER, PII_SUBJECT_HEADER, SecurityManager,
    extract_pii_fields_from_json_schema,
};
use chaski_core::{
    Broker, BrokerError, BrokerResult, EventPage, REPAIR_ATTEMPT_HEADER, ReflectionGuard,
    StreamQuery, SubscriptionOptions, format_positions, normalize_namespace, parse_positions,
    query_stream,
};
use chaski_log::StreamConfig;
use chaski_proto::v1::{CloudEventEnvelope, Delivery, StartPosition};
use chaski_schema::SchemaRegistry;
use futures::Stream;
use serde::{Deserialize, Serialize};

use crate::boundary::{Caller, auth_error_response};
type RequestCaller = Option<axum::Extension<Caller>>;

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
    reflection: Arc<ReflectionGuard>,
}

/// Builds the `axum` HTTP/SSE/WebSocket/Admin router.
#[allow(clippy::too_many_arguments)]
pub fn build_router(
    broker: Arc<Broker>,
    schema_registry: Arc<SchemaRegistry>,
    security: Arc<SecurityManager>,
    reflection: Arc<ReflectionGuard>,
) -> Router {
    broker_router(AppState {
        broker,
        schema_registry,
        security,
        extensions: Some(Extensions { reflection }),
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

impl AppState {
    fn caller(&self, extension: RequestCaller) -> Caller {
        extension.map_or_else(
            || Caller::unverified(Arc::clone(&self.security)),
            |axum::Extension(caller)| caller,
        )
    }
}

fn broker_router(state: AppState) -> Router {
    let schemas = Arc::clone(&state.schema_registry);
    let streams = Arc::clone(&state.broker);
    state
        .security
        .set_schema_pii_lookup(Arc::new(move |ns, stream| {
            // A fork carries the personal data of the stream it came from.
            streams.stream_metadata(ns, stream).map_or_else(
                |_| resolve_schema_pii_fields(&schemas, ns, stream),
                |found| {
                    let owner = found.schema_stream();
                    resolve_schema_pii_fields(&schemas, &owner.namespace, &owner.name)
                },
            )
        }));
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/writez", get(writez))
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
            "/v1/namespaces/{ns}/streams/{stream}/ack",
            post(ack_delivery),
        )
        .route(
            "/v1/namespaces/{ns}/streams/{stream}/nack",
            post(nack_delivery),
        )
        .route(
            "/ws/v1/namespaces/{ns}/streams/{stream}/subscribe",
            get(subscribe_ws),
        )
        .with_state(state)
}

async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    available(state.broker.storage_ready().await)
}

/// Whether this member takes publications now. In a cluster only the leader does, and only while
/// it reaches a majority.
async fn writez(State(state): State<AppState>) -> impl IntoResponse {
    available(state.broker.can_publish().await && state.broker.storage_ready().await)
}

fn available(yes: bool) -> impl IntoResponse {
    if yes {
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

/// Maps an admission failure to the documented HTTP status of the publish routes.
pub(crate) fn ingest_error_response(err: &IngestError) -> Response {
    let (status, kind) = match err {
        IngestError::Denied(err) => return auth_error_response(err),
        IngestError::Guardrail(_) => (StatusCode::UNPROCESSABLE_ENTITY, "guardrail"),
        IngestError::Provenance(_) => {
            return (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({ "error": err.to_string(), "provenance": "rejected" })),
            )
                .into_response();
        }
        IngestError::Erased(_) => (StatusCode::GONE, "privacy"),
        IngestError::Unprotected(_) => (StatusCode::UNPROCESSABLE_ENTITY, "privacy"),
    };
    (
        status,
        Json(serde_json::json!({ "error": err.to_string(), kind: "blocked" })),
    )
        .into_response()
}

#[allow(clippy::too_many_lines)]
async fn publish_event(
    caller: RequestCaller,
    State(state): State<AppState>,
    Path((ns, stream)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<PublishEventBody>,
) -> Result<(StatusCode, Json<serde_json::Value>), Response> {
    let _handler = crate::publish_timing::HANDLER.start();
    let validation = crate::publish_timing::VALIDATION.start();
    let caller = state.caller(caller);
    caller
        .check_publish(&ns, &stream)
        .map_err(|e| auth_error_response(&e))?;
    let payload_bytes = serde_json::to_vec(&body.payload)
        .map_err(|e| HttpError(BrokerError::InvalidArgument(e.to_string())).into_response())?;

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
    if let Some(extra) = headers.get(PII_FIELDS_HEADER).and_then(|v| v.to_str().ok()) {
        let fields = env_headers.entry(PII_FIELDS_HEADER.to_owned()).or_default();
        if !fields.is_empty() {
            fields.push(',');
        }
        fields.push_str(extra);
    }
    if let Some(subject) = headers
        .get(PII_SUBJECT_HEADER)
        .and_then(|v| v.to_str().ok())
    {
        env_headers
            .entry(PII_SUBJECT_HEADER.to_owned())
            .or_insert_with(|| subject.to_owned());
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

    state
        .security
        .admit_event(
            &caller.principal(),
            &normalize_namespace(&ns),
            &stream,
            &mut env,
            true,
        )
        .await
        .map_err(|err| ingest_error_response(&err))?;
    if !caller.is_active().await {
        return Err(StatusCode::FORBIDDEN.into_response());
    }
    if let Ok(meta) = state.broker.stream_metadata(&ns, &stream)
        && meta.config.encrypted
    {
        chaski_core::validate_sealed(&mut env, &meta.stream_id)
            .map_err(|err| HttpError(err).into_response())?;
    }
    drop(validation);
    let result = {
        let _broker = crate::publish_timing::BROKER.start();
        let slot = state.broker.admit_publish().await.map_err(|_| {
            let wait = u64::try_from(state.broker.retry_after().as_millis()).unwrap_or(u64::MAX);
            (
                StatusCode::TOO_MANY_REQUESTS,
                // The header has whole seconds only.
                [(header::RETRY_AFTER, wait.div_ceil(1000).to_string())],
                Json(serde_json::json!({
                    "code": "PUBLISH_CAPACITY_REACHED",
                    "error": "publish capacity reached",
                    "retry_after_ms": wait,
                })),
            )
                .into_response()
        })?;
        state
            .broker
            .publish_admitted(slot, &ns, &stream, env.clone())
            .await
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

fn resolve_schema_pii_fields(registry: &SchemaRegistry, ns: &str, stream: &str) -> Vec<String> {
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
    caller: RequestCaller,
    State(state): State<AppState>,
    Path((ns, stream)): Path<(String, String)>,
    Json(query): Json<StreamQuery>,
) -> Result<Json<serde_json::Value>, Response> {
    state
        .caller(caller)
        .check_history(&ns, &stream)
        .await
        .map_err(|e| auth_error_response(&e))?;
    let res = query_stream(&state.broker, &ns, &stream, &query)
        .await
        .map_err(|err| HttpError(err).into_response())?;
    Ok(Json(serde_json::to_value(res).unwrap_or_default()))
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
    /// First sequence of every partition. `cursor` replaces it from the second page on.
    from_sequence: Option<u64>,
    /// `next_cursor` of the last page.
    cursor: Option<String>,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    decrypt_pii: bool,
}

const fn default_limit() -> usize {
    100
}

async fn list_events(
    caller: RequestCaller,
    State(state): State<AppState>,
    Path((ns, stream)): Path<(String, String)>,
    Query(q): Query<ListEventsQuery>,
) -> Result<Json<serde_json::Value>, Response> {
    let caller = state.caller(caller);
    caller
        .check_history(&ns, &stream)
        .await
        .map_err(|e| auth_error_response(&e))?;
    if q.decrypt_pii && !caller.may_decrypt() {
        return Err(StatusCode::FORBIDDEN.into_response());
    }
    let page = read_page(&state.broker, &ns, &stream, &q)
        .await
        .map_err(|err| HttpError(err).into_response())?;
    let mut events: Vec<serde_json::Value> = page.events.iter().map(delivery_to_json).collect();
    if q.decrypt_pii {
        let privacy = state.security.privacy();
        for ev in &mut events {
            if let Some(payload) = ev.get_mut("payload") {
                let _ = privacy.decrypt_pii_fields(payload).await;
            }
        }
    }
    Ok(Json(serde_json::json!({
        "events": events,
        "next_cursor": format_positions(&page.next),
        "has_more": page.has_more,
    })))
}

async fn read_page(
    broker: &Broker,
    ns: &str,
    stream: &str,
    q: &ListEventsQuery,
) -> BrokerResult<EventPage> {
    let Some(cursor) = &q.cursor else {
        let from = q.from_sequence.unwrap_or(1);
        return broker.read_event_page(ns, stream, |_| from, q.limit).await;
    };
    if q.from_sequence.is_some() {
        return Err(BrokerError::InvalidArgument(
            "send cursor or from_sequence, not both".into(),
        ));
    }
    let partitions = broker.stream_metadata(ns, stream)?.config.partitions;
    let start = parse_positions(cursor, partitions)
        .map_err(|why| BrokerError::InvalidArgument(format!("invalid cursor: {why}")))?;
    // A partition that the cursor does not name was added after it.
    broker
        .read_event_page(ns, stream, |p| start.get(&p).copied().unwrap_or(1), q.limit)
        .await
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
    caller: RequestCaller,
    State(state): State<AppState>,
    Path((ns, stream)): Path<(String, String)>,
    Query(q): Query<SubscribeQuery>,
) -> Result<Sse<impl Stream<Item = Result<SseEvent, Infallible>>>, Response> {
    use futures::StreamExt;
    use tokio_stream::wrappers::ReceiverStream;

    let caller = state.caller(caller);
    caller
        .check_consume(&ns, &stream, &q.group)
        .await
        .map_err(|e| auth_error_response(&e))?;
    let rx = state
        .broker
        .subscribe(query_to_opts(ns, stream, q))
        .await
        .map_err(|err| HttpError(err).into_response())?;
    let stream = ReceiverStream::new(rx)
        .take_while(move |_| {
            let caller = caller.clone();
            async move { caller.is_active().await }
        })
        .map(|delivery| {
            let data = delivery_to_json(&delivery).to_string();
            Ok(SseEvent::default().event("message").data(data))
        });

    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

async fn subscribe_ws(
    caller: RequestCaller,
    State(state): State<AppState>,
    Path((ns, stream)): Path<(String, String)>,
    Query(q): Query<SubscribeQuery>,
    ws: WebSocketUpgrade,
) -> Result<Response, Response> {
    let caller = state.caller(caller);
    caller
        .check_consume(&ns, &stream, &q.group)
        .await
        .map_err(|e| auth_error_response(&e))?;
    let (namespace, name, group) = (ns.clone(), stream.clone(), q.group.clone());
    let rx = state
        .broker
        .subscribe(query_to_opts(ns, stream, q))
        .await
        .map_err(|err| HttpError(err).into_response())?;
    let deliveries = GroupCaller {
        broker: Arc::clone(&state.broker),
        caller,
        namespace,
        stream: name,
        group,
    };
    Ok(ws.on_upgrade(move |socket| handle_ws(socket, rx, deliveries)))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AckBody {
    group: String,
    delivery_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NackBody {
    group: String,
    delivery_id: String,
    #[serde(default)]
    reason: String,
    /// Zero waits longer with each attempt.
    #[serde(default)]
    retry_delay_ms: u64,
}

/// A message of a WebSocket subscriber.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum WsAnswer {
    Ack {
        ack: String,
    },
    Nack {
        nack: String,
        #[serde(default)]
        reason: String,
        #[serde(default)]
        retry_delay_ms: u64,
    },
}

/// The consumer group that a caller answers for.
struct GroupCaller {
    broker: Arc<Broker>,
    caller: Caller,
    namespace: String,
    stream: String,
    group: String,
}

impl GroupCaller {
    async fn check(&self) -> Result<(), Response> {
        if self.group.is_empty() {
            let error =
                BrokerError::InvalidArgument("deliveries without a group end by themselves".into());
            return Err(HttpError(error).into_response());
        }
        self.caller
            .check_consume(&self.namespace, &self.stream, &self.group)
            .await
            .map_err(|e| auth_error_response(&e))
    }

    async fn ack(&self, delivery_id: &str) -> Result<serde_json::Value, Response> {
        self.check().await?;
        let acknowledged = self
            .broker
            .ack_async(&self.namespace, &self.stream, &self.group, delivery_id)
            .await
            .map_err(|err| HttpError(err).into_response())?;
        Ok(serde_json::json!({ "acknowledged": acknowledged }))
    }

    async fn nack(
        &self,
        delivery_id: &str,
        reason: &str,
        retry_delay_ms: u64,
    ) -> Result<serde_json::Value, Response> {
        self.check().await?;
        let (namespace, stream, group) = (&self.namespace, &self.stream, &self.group);
        let done = self
            .broker
            .nack(
                namespace,
                stream,
                group,
                delivery_id,
                reason,
                retry_delay_ms,
            )
            .await
            .map_err(|err| HttpError(err).into_response())?;
        Ok(serde_json::json!({
            "requeued": done.requeued,
            "dead_lettered": done.dead_lettered,
        }))
    }

    /// Carries out a message of the subscriber and answers it with the same delivery ID.
    async fn answer(&self, text: &str) -> serde_json::Value {
        let (name, delivery_id, result) = match serde_json::from_str(text) {
            Ok(WsAnswer::Ack { ack }) => {
                let result = self.ack(&ack).await;
                ("ack", ack, result)
            }
            Ok(WsAnswer::Nack {
                nack,
                reason,
                retry_delay_ms,
            }) => {
                let result = self.nack(&nack, &reason, retry_delay_ms).await;
                ("nack", nack, result)
            }
            Err(_) => {
                return serde_json::json!({
                    "status": 400,
                    "error": "expected {\"ack\": \"<delivery_id>\"} or {\"nack\": \"<delivery_id>\"}",
                });
            }
        };
        let mut reply = match result {
            Ok(reply) => reply,
            Err(response) => {
                let status = response.status().as_u16();
                let body = axum::body::to_bytes(response.into_body(), 64 * 1024).await;
                let error = body
                    .ok()
                    .and_then(|body| serde_json::from_slice::<serde_json::Value>(&body).ok())
                    .and_then(|body| body.get("error").cloned());
                serde_json::json!({ "status": status, "error": error })
            }
        };
        reply[name] = delivery_id.into();
        reply
    }
}

async fn ack_delivery(
    caller: RequestCaller,
    State(state): State<AppState>,
    Path((namespace, stream)): Path<(String, String)>,
    Json(body): Json<AckBody>,
) -> Result<Json<serde_json::Value>, Response> {
    let deliveries = GroupCaller {
        caller: state.caller(caller),
        broker: state.broker,
        namespace,
        stream,
        group: body.group,
    };
    deliveries.ack(&body.delivery_id).await.map(Json)
}

async fn nack_delivery(
    caller: RequestCaller,
    State(state): State<AppState>,
    Path((namespace, stream)): Path<(String, String)>,
    Json(body): Json<NackBody>,
) -> Result<Json<serde_json::Value>, Response> {
    let deliveries = GroupCaller {
        caller: state.caller(caller),
        broker: state.broker,
        namespace,
        stream,
        group: body.group,
    };
    deliveries
        .nack(&body.delivery_id, &body.reason, body.retry_delay_ms)
        .await
        .map(Json)
}

/// Answers of one WebSocket subscriber that are carried out at the same time.
const MAX_WS_ANSWERS: usize = 64;

async fn handle_ws(
    mut socket: WebSocket,
    mut rx: tokio::sync::mpsc::Receiver<Delivery>,
    deliveries: GroupCaller,
) {
    use futures::StreamExt;

    // An answer waits for a handoff in progress, and a handoff waits until this loop takes the
    // delivery. So answers must not hold up the loop.
    let mut answers = futures::stream::FuturesUnordered::new();
    loop {
        let message = tokio::select! {
            delivery = rx.recv() => {
                let Some(delivery) = delivery else { break };
                delivery_to_json(&delivery)
            }
            Some(reply) = answers.next() => reply,
            received = socket.recv(), if answers.len() < MAX_WS_ANSWERS => match received {
                Some(Ok(WsMessage::Text(text))) => {
                    let deliveries = &deliveries;
                    answers.push(async move { deliveries.answer(&text).await });
                    continue;
                }
                None | Some(Err(_) | Ok(WsMessage::Close(_))) => break,
                Some(Ok(_)) => continue,
            },
        };
        if !deliveries.caller.is_active().await {
            break;
        }
        let text = message.to_string();
        if socket.send(WsMessage::Text(text.into())).await.is_err() {
            break;
        }
    }
}

pub(crate) struct HttpError(pub(crate) BrokerError);

impl From<BrokerError> for HttpError {
    fn from(value: BrokerError) -> Self {
        Self(value)
    }
}

impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        if let BrokerError::Log(ref error) = self.0 {
            if let Some(reason) = error.capacity() {
                return (StatusCode::INSUFFICIENT_STORAGE, [("retry-after","5")],
                    Json(serde_json::json!({"code":"STORAGE_CAPACITY_EXHAUSTED","error":reason,"retry_after_ms":5000}))).into_response();
            }
            if matches!(error, chaski_log::LogError::Fenced) {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(serde_json::json!({"error":"storage fenced","outcome":"unknown"})),
                )
                    .into_response();
            }
        }
        let status = match self.0 {
            BrokerError::StreamNotFound { .. } | BrokerError::DeliveryNotFound(_) => {
                StatusCode::NOT_FOUND
            }
            BrokerError::StreamAlreadyExists { .. }
            | BrokerError::IdempotencyConflict { .. }
            | BrokerError::ForkConflict { .. } => StatusCode::CONFLICT,
            BrokerError::InvalidArgument(_) => StatusCode::BAD_REQUEST,
            BrokerError::SchemaValidation(_) | BrokerError::ChainTooLong { .. } => {
                StatusCode::UNPROCESSABLE_ENTITY
            }
            BrokerError::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
            // A follower or a leader without a majority is a retryable condition, not a fault.
            BrokerError::ControlPlane(_)
            | BrokerError::Log(
                chaski_log::LogError::NotLeader { .. } | chaski_log::LogError::NoQuorum { .. },
            ) => StatusCode::SERVICE_UNAVAILABLE,
            BrokerError::Delivery(_) => StatusCode::BAD_GATEWAY,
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
