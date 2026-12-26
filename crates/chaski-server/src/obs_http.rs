//! Observability endpoints: Prometheus `/metrics`, Causation Graph API,
//! Orphan Case/Causation Detector, Replay Regression Diff Harness, and DLQ Triage/Redrive.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_agents::{AgentRegistry, TaskManager};
use chaski_auth::EgressFirewall;
use chaski_core::{
    Broker, BrokerError, ExecutionJournal, build_causation_graph, causation_graph_to_otlp_json,
    diff_event_traces, event_ndjson, inspect_dlq, now_ns, redrive_dlq, replay_stream,
};
use chaski_db::ChaskiDb;
use chaski_gateway_a2a::A2aGateway;
use chaski_gateway_ai::AiGateway;
use chaski_gateway_mcp::McpGateway;
use chaski_log::{RaftNode, RaftRole};
use chaski_schema::SchemaRegistry;
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Clone)]
struct ObsState {
    broker: Arc<Broker>,
    schema_registry: Arc<SchemaRegistry>,
    agent_registry: Arc<AgentRegistry>,
    task_manager: Arc<TaskManager>,
    ai_gateway: Arc<AiGateway>,
    mcp_gateway: Arc<McpGateway>,
    a2a_gateway: Arc<A2aGateway>,
    chaskidb: Arc<ChaskiDb>,
    egress: Arc<EgressFirewall>,
    started_at: Instant,
}

/// Builds the `/metrics` and `/admin/v1/{causation,orphans,replay,dlq}` router.
#[allow(clippy::too_many_arguments)]
pub fn build_obs_router(
    broker: Arc<Broker>,
    schema_registry: Arc<SchemaRegistry>,
    agent_registry: Arc<AgentRegistry>,
    task_manager: Arc<TaskManager>,
    ai_gateway: Arc<AiGateway>,
    mcp_gateway: Arc<McpGateway>,
    a2a_gateway: Arc<A2aGateway>,
    chaskidb: Arc<ChaskiDb>,
    egress: Arc<EgressFirewall>,
) -> Router {
    let state = ObsState {
        broker,
        schema_registry,
        agent_registry,
        task_manager,
        ai_gateway,
        mcp_gateway,
        a2a_gateway,
        chaskidb,
        egress,
        started_at: Instant::now(),
    };

    Router::new()
        .route("/metrics", get(prometheus_metrics))
        .route("/admin/v1/causation", get(get_causation_graph))
        .route("/admin/v1/orphans", get(get_orphans))
        .route("/admin/v1/topology", get(get_topology))
        .route("/admin/v1/replay/run", post(run_replay))
        .route("/admin/v1/replay/diff", post(diff_replay))
        .route("/admin/v1/dlq/{ns}/{stream}", get(get_dlq))
        .route(
            "/admin/v1/dlq/{ns}/{stream}/redrive",
            post(post_dlq_redrive),
        )
        .route(
            "/admin/v1/journal/{task_id}/steps",
            get(list_journal_steps).post(record_journal_step),
        )
        .route(
            "/admin/v1/journal/{task_id}/steps/{step_key}",
            get(get_journal_step),
        )
        .route("/admin/v1/traces/otlp", get(get_otlp_traces))
        .route("/admin/v1/traces/otlp/push", post(push_otlp_traces))
        .route("/admin/v1/audit/export", get(export_audit_ndjson))
        .with_state(state)
}

#[allow(clippy::too_many_lines)]
async fn prometheus_metrics(State(state): State<ObsState>) -> Response {
    let mut out = String::with_capacity(2048);

    chaski_log::timing::render(&mut out);
    state.broker.render_writer_lanes(&mut out);
    crate::publish_timing::render(&mut out);
    let audit = chaski_auth::audit::audit_timing();
    for (metric, value) in [
        ("batches", audit.batches),
        ("refused", audit.refused),
        ("lock_acquisitions", audit.locks),
        ("lock_wait_microseconds", audit.wait_us),
        ("append_microseconds", audit.append_us),
        ("append_failures", audit.failures),
    ] {
        let _ = writeln!(out, "# TYPE chaski_security_audit_{metric}_total counter");
        let _ = writeln!(out, "chaski_security_audit_{metric}_total {value}");
    }
    if let Some((limit, refused)) = state.broker.admission_metrics() {
        let _ = writeln!(
            out,
            "chaski_publish_limit {limit}\nchaski_publish_refused_total {refused}"
        );
    }
    if let Some((limit, refused)) = state.broker.chain_metrics() {
        let _ = writeln!(
            out,
            "# HELP chaski_event_chain_refused_total Events refused because too many others led to them.\n\
             # TYPE chaski_event_chain_refused_total counter\n\
             chaski_event_chain_refused_total {refused}\n\
             # TYPE chaski_event_chain_limit gauge\n\
             chaski_event_chain_limit {limit}"
        );
    }
    if let Some(node) = state.broker.raft() {
        render_cluster(&mut out, node).await;
    }
    let uptime = state.started_at.elapsed().as_secs();
    let _ = writeln!(
        out,
        "# HELP chaski_uptime_seconds Broker uptime in seconds."
    );
    let _ = writeln!(out, "# TYPE chaski_uptime_seconds gauge");
    let _ = writeln!(out, "chaski_uptime_seconds {uptime}");

    let streams = state.broker.list_streams("").await.unwrap_or_default();
    let _ = writeln!(out, "# HELP chaski_streams_total Number of active streams.");
    let _ = writeln!(out, "# TYPE chaski_streams_total gauge");
    let _ = writeln!(out, "chaski_streams_total {}", streams.len());

    let _ = writeln!(
        out,
        "# HELP chaski_delayed_events_failing Due delayed events that could not be stored yet."
    );
    let _ = writeln!(out, "# TYPE chaski_delayed_events_failing gauge");
    let _ = writeln!(
        out,
        "chaski_delayed_events_failing {}",
        state.broker.failing_delayed_events()
    );

    let _ = writeln!(
        out,
        "# HELP chaski_stream_messages_total Messages stored per stream."
    );
    let _ = writeln!(out, "# TYPE chaski_stream_messages_total gauge");
    for s in &streams {
        let ns = escape_label(&s.meta.config.namespace);
        let name = escape_label(&s.meta.config.name);
        let _ = writeln!(
            out,
            "chaski_stream_messages_total{{namespace=\"{ns}\",stream=\"{name}\"}} {}",
            s.total_messages
        );
    }

    let subjects = state
        .schema_registry
        .list_subjects(false)
        .unwrap_or_default();
    let _ = writeln!(
        out,
        "# HELP chaski_schemas_total Registered schema subjects."
    );
    let _ = writeln!(out, "# TYPE chaski_schemas_total gauge");
    let _ = writeln!(out, "chaski_schemas_total {}", subjects.len());

    let agents = state.agent_registry.list("");
    let _ = writeln!(
        out,
        "# HELP chaski_agents_registered_total Registered agents."
    );
    let _ = writeln!(out, "# TYPE chaski_agents_registered_total gauge");
    let _ = writeln!(out, "chaski_agents_registered_total {}", agents.len());

    let tasks = state.task_manager.list_tasks("").await;
    let mut by_state: BTreeMap<String, usize> = BTreeMap::new();
    for t in &tasks {
        *by_state.entry(t.state.to_string()).or_insert(0) += 1;
    }
    let _ = writeln!(
        out,
        "# HELP chaski_tasks_total Tasks grouped by A2A FSM state."
    );
    let _ = writeln!(out, "# TYPE chaski_tasks_total gauge");
    for (st, cnt) in by_state {
        let _ = writeln!(out, "chaski_tasks_total{{state=\"{st}\"}} {cnt}");
    }

    let ai = state.ai_gateway.stats().await;
    let _ = writeln!(out, "# TYPE chaski_ai_gateway_requests_total counter");
    let _ = writeln!(out, "chaski_ai_gateway_requests_total {}", ai.total_calls);
    let _ = writeln!(out, "# TYPE chaski_ai_gateway_cache_hits_total counter");
    let _ = writeln!(out, "chaski_ai_gateway_cache_hits_total {}", ai.cache_hits);
    for (metric, value) in [
        ("misses", ai.cache_misses),
        ("stale", ai.cache_stale),
        ("fills_refused", ai.cache_fills_refused),
    ] {
        let name = format!("chaski_ai_gateway_cache_{metric}_total");
        let _ = writeln!(out, "# TYPE {name} counter\n{name} {value}");
    }
    let _ = writeln!(out, "# TYPE chaski_ai_gateway_tokens_total counter");
    let _ = writeln!(out, "chaski_ai_gateway_tokens_total {}", ai.total_tokens);
    let _ = writeln!(
        out,
        "# TYPE chaski_ai_gateway_cost_usd_micros_total counter"
    );
    let _ = writeln!(
        out,
        "chaski_ai_gateway_cost_usd_micros_total {}",
        ai.total_cost_usd_micros
    );

    let mcp = state.mcp_gateway.stats();
    let _ = writeln!(out, "# TYPE chaski_mcp_tool_calls_total counter");
    let _ = writeln!(out, "chaski_mcp_tool_calls_total {}", mcp.total_tool_calls);
    let _ = writeln!(out, "# TYPE chaski_mcp_proxied_calls_total counter");
    let _ = writeln!(
        out,
        "chaski_mcp_proxied_calls_total {}",
        mcp.proxied_tool_calls
    );
    let _ = writeln!(out, "# TYPE chaski_mcp_denied_calls_total counter");
    let _ = writeln!(out, "chaski_mcp_denied_calls_total {}", mcp.denied_calls);

    let a2a = state.a2a_gateway.stats();
    let _ = writeln!(out, "# TYPE chaski_a2a_messages_total counter");
    let _ = writeln!(out, "chaski_a2a_messages_total {}", a2a.messages_received);
    let _ = writeln!(out, "# TYPE chaski_a2a_remote_delegations_total counter");
    let _ = writeln!(
        out,
        "chaski_a2a_remote_delegations_total {}",
        a2a.remote_delegations
    );
    let _ = writeln!(out, "# TYPE chaski_a2a_federated_agents_total gauge");
    let _ = writeln!(
        out,
        "chaski_a2a_federated_agents_total {}",
        a2a.federated_agents
    );

    let db_metrics = state.chaskidb.prometheus_metrics().await;
    out.push_str(&db_metrics);

    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        out,
    )
        .into_response()
}

/// Consensus as this member sees it. A standalone broker has none of these.
async fn render_cluster(out: &mut String, node: &RaftNode) {
    let status = node.status().await;
    let last = status.log_base + status.log_len as u64;
    let mut metric = |kind, name, help, value: &dyn std::fmt::Display| {
        let _ = writeln!(
            out,
            "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
        );
    };
    for (name, help, value) in [
        (
            "chaski_raft_term",
            "Current term of the consensus.",
            status.current_term,
        ),
        (
            "chaski_raft_is_leader",
            "1 on the member that leads.",
            u64::from(status.role == RaftRole::Leader),
        ),
        (
            "chaski_raft_has_leader",
            "1 while this member knows a leader.",
            u64::from(status.leader_id.is_some()),
        ),
        (
            "chaski_raft_healthy",
            "0 once this member cannot take part any more. Look at its log.",
            u64::from(!node.is_faulted()),
        ),
        (
            "chaski_raft_last_index",
            "Last position in the log of this member.",
            last,
        ),
        (
            "chaski_raft_commit_index",
            "Last committed position that this member knows.",
            status.commit_index,
        ),
        (
            "chaski_raft_applied_index",
            "Last position that this member has applied.",
            status.last_applied,
        ),
    ] {
        metric("gauge", name, help, &value);
    }
    metric(
        "counter",
        "chaski_raft_leaders_seen_total",
        "Times a member began to lead, since this one started.",
        &node.leaders_seen(),
    );
    if let Some(age) = node.majority_age() {
        metric(
            "gauge",
            "chaski_raft_majority_age_seconds",
            "On the leader: time since a majority last answered.",
            &age.as_secs_f64(),
        );
    }
    if status.role == RaftRole::Leader {
        let name = "chaski_raft_peer_lag_entries";
        let _ = writeln!(
            out,
            "# HELP {name} On the leader: log entries that a peer does not hold yet.\n# TYPE {name} gauge"
        );
        for peer in &status.peers {
            let held = status.match_index.get(peer).copied().unwrap_or(0);
            let _ = writeln!(
                out,
                "{name}{{peer=\"{peer}\"}} {}",
                last.saturating_sub(held)
            );
        }
    }
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

#[derive(Debug, Deserialize)]
struct CausationQuery {
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    task_id: Option<String>,
    #[serde(default)]
    correlation_id: Option<String>,
    #[serde(default = "default_limit")]
    limit: usize,
}

const fn default_limit() -> usize {
    200
}

async fn get_causation_graph(
    State(state): State<ObsState>,
    Query(q): Query<CausationQuery>,
) -> Result<Json<Value>, ObsHttpError> {
    let graph = build_causation_graph(
        &state.broker,
        &q.namespace,
        q.task_id.as_deref(),
        q.correlation_id.as_deref(),
        q.limit,
    )
    .await?;
    Ok(Json(serde_json::to_value(graph).unwrap_or_default()))
}

#[derive(Debug, Deserialize)]
struct OrphanQuery {
    #[serde(default)]
    namespace: String,
    /// Stale threshold for non-terminal tasks in milliseconds (default 60s).
    #[serde(default = "default_stale_ms")]
    stale_ms: u64,
}

const fn default_stale_ms() -> u64 {
    60_000
}

async fn get_orphans(
    State(state): State<ObsState>,
    Query(q): Query<OrphanQuery>,
) -> Result<Json<Value>, ObsHttpError> {
    let graph = build_causation_graph(&state.broker, &q.namespace, None, None, 200).await?;
    let complete = graph.complete;
    let orphan_events: Vec<_> = graph.nodes.into_iter().filter(|n| n.is_orphan).collect();

    let now = now_ns();
    let stale_ns = i64::try_from(q.stale_ms.saturating_mul(1_000_000)).unwrap_or(i64::MAX);
    let tasks = state.task_manager.list_tasks(&q.namespace).await;
    let stale_tasks: Vec<_> = tasks
        .into_iter()
        .filter(|t| !t.state.is_terminal() && now.saturating_sub(t.updated_at_ns) >= stale_ns)
        .collect();

    Ok(Json(json!({
        "orphan_events": orphan_events,
        "complete": complete,
        "stale_tasks": stale_tasks,
        "total_orphans": orphan_events.len() + stale_tasks.len(),
    })))
}

async fn get_topology(State(state): State<ObsState>) -> Json<Value> {
    let mut nodes: Vec<Value> = vec![json!({
        "id": "broker:chaski",
        "kind": "broker",
        "label": "Chaski Broker",
        "status": "online",
    })];
    let mut edges: Vec<Value> = Vec::new();

    for s in state.broker.list_streams("").await.unwrap_or_default() {
        let sid = format!("stream:{}/{}", s.meta.config.namespace, s.meta.config.name);
        nodes.push(json!({
            "id": sid,
            "kind": "stream",
            "label": format!("{}/{}", s.meta.config.namespace, s.meta.config.name),
            "status": if s.meta.config.schemaless { "schemaless" } else { "contract" },
            "messages": s.total_messages,
        }));
        edges.push(json!({
            "from": "broker:chaski",
            "to": sid,
            "label": "stores",
        }));
    }

    for a in state.agent_registry.list("") {
        let aid = format!("agent:{}", a.agent_id);
        let kind = if a.agent_id.starts_with("mcp-proxy:") {
            "mcp_proxy"
        } else if a.agent_id.starts_with("a2a-remote:") {
            "a2a_remote"
        } else {
            "agent"
        };
        nodes.push(json!({
            "id": aid,
            "kind": kind,
            "label": if a.name.is_empty() { a.agent_id.clone() } else { a.name.clone() },
            "status": format!("{}/{} slots", a.in_flight, a.max_concurrency),
            "capabilities": a.capabilities.iter().map(|c| c.name.clone()).collect::<Vec<_>>(),
        }));
        edges.push(json!({
            "from": aid,
            "to": "broker:chaski",
            "label": kind,
        }));
    }

    let ai_stats = state.ai_gateway.stats().await;
    for p in ai_stats.providers {
        let pid = format!("llm:{}", p.name);
        nodes.push(json!({
            "id": pid,
            "kind": "llm_provider",
            "label": p.name,
            "status": format!("{:?}", p.circuit),
        }));
        edges.push(json!({
            "from": "broker:chaski",
            "to": pid,
            "label": "ai_gateway",
        }));
    }

    Json(json!({
        "nodes": nodes,
        "edges": edges,
    }))
}

#[derive(Debug, Deserialize)]
struct ReplayRunBody {
    #[serde(default = "default_ns")]
    namespace: String,
    source_stream: String,
    target_stream: String,
    #[serde(default = "default_from_seq")]
    from_sequence: u64,
    #[serde(default = "default_limit")]
    limit: usize,
}

fn default_ns() -> String {
    "default".to_owned()
}

const fn default_from_seq() -> u64 {
    1
}

async fn run_replay(
    State(state): State<ObsState>,
    Json(body): Json<ReplayRunBody>,
) -> Result<Json<Value>, ObsHttpError> {
    let outcome = replay_stream(
        &state.broker,
        &body.namespace,
        &body.source_stream,
        &body.target_stream,
        body.from_sequence,
        body.limit,
    )
    .await?;
    Ok(Json(json!({
        "source_stream": body.source_stream,
        "target_stream": body.target_stream,
        "replayed_count": outcome.replayed,
        "complete": outcome.complete,
    })))
}

#[derive(Debug, Deserialize)]
struct ReplayDiffBody {
    #[serde(default = "default_ns")]
    namespace: String,
    baseline_stream: String,
    candidate_stream: String,
    #[serde(default = "default_limit")]
    limit: usize,
}

async fn diff_replay(
    State(state): State<ObsState>,
    Json(body): Json<ReplayDiffBody>,
) -> Result<Json<Value>, ObsHttpError> {
    let baseline = state
        .broker
        .read_all_events(&body.namespace, &body.baseline_stream, body.limit)
        .await?;
    let candidate = state
        .broker
        .read_all_events(&body.namespace, &body.candidate_stream, body.limit)
        .await?;
    let report = diff_event_traces(&baseline.events, &candidate.events);
    let mut report = serde_json::to_value(report).unwrap_or_default();
    report["complete"] = (baseline.complete && candidate.complete).into();
    Ok(Json(report))
}

#[derive(Debug, Deserialize)]
struct DlqQuery {
    #[serde(default)]
    group: Option<String>,
    #[serde(default = "default_limit")]
    limit: usize,
}

async fn get_dlq(
    State(state): State<ObsState>,
    Path((ns, stream)): Path<(String, String)>,
    Query(q): Query<DlqQuery>,
) -> Result<Json<Value>, ObsHttpError> {
    let entries = inspect_dlq(&state.broker, &ns, &stream, q.group.as_deref(), q.limit).await?;
    Ok(Json(json!({
        "namespace": ns,
        "stream": stream,
        "dlq_stream": format!("{stream}.dlq"),
        "count": entries.len(),
        "entries": entries,
    })))
}

#[derive(Debug, Default, Deserialize)]
struct RedriveBody {
    #[serde(default)]
    group: Option<String>,
    #[serde(default)]
    sequences: Vec<u64>,
    #[serde(default = "default_limit")]
    limit: usize,
}

async fn post_dlq_redrive(
    State(state): State<ObsState>,
    Path((ns, stream)): Path<(String, String)>,
    body: Option<Json<RedriveBody>>,
) -> Result<Json<Value>, ObsHttpError> {
    let req = body.map(|b| b.0).unwrap_or_default();
    let report = redrive_dlq(
        &state.broker,
        &ns,
        &stream,
        req.group.as_deref(),
        &req.sequences,
        if req.limit == 0 { 200 } else { req.limit },
    )
    .await?;
    Ok(Json(serde_json::to_value(report).unwrap_or_default()))
}

#[derive(Debug, Deserialize)]
struct RecordStepBody {
    step_key: String,
    #[serde(default)]
    input_event_id: String,
    #[serde(default = "default_step_kind")]
    kind: String,
    result: Value,
}

fn default_step_kind() -> String {
    "step".to_owned()
}

async fn record_journal_step(
    State(state): State<ObsState>,
    Path(task_id): Path<String>,
    Json(body): Json<RecordStepBody>,
) -> Result<Json<Value>, ObsHttpError> {
    let journal = ExecutionJournal::new(Arc::clone(&state.broker));
    let step = journal
        .record_step(
            &task_id,
            &body.step_key,
            &body.input_event_id,
            &body.kind,
            body.result,
        )
        .await?;
    Ok(Json(serde_json::to_value(step).unwrap_or_default()))
}

async fn list_journal_steps(
    State(state): State<ObsState>,
    Path(task_id): Path<String>,
) -> Result<Json<Value>, ObsHttpError> {
    let journal = ExecutionJournal::new(Arc::clone(&state.broker));
    let steps = journal.list_steps(&task_id).await?;
    Ok(Json(json!({ "task_id": task_id, "steps": steps })))
}

async fn get_journal_step(
    State(state): State<ObsState>,
    Path((task_id, step_key)): Path<(String, String)>,
) -> Result<Response, ObsHttpError> {
    let journal = ExecutionJournal::new(Arc::clone(&state.broker));
    match journal.get_step(&task_id, &step_key).await? {
        Some(step) => Ok(Json(serde_json::to_value(step).unwrap_or_default()).into_response()),
        None => Ok((
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("step '{step_key}' not found for task '{task_id}'") })),
        )
            .into_response()),
    }
}

#[derive(Debug, Deserialize)]
struct OtlpQuery {
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    task_id: String,
    #[serde(default)]
    correlation_id: String,
    #[serde(default)]
    service_name: String,
    #[serde(default = "default_otlp_limit")]
    limit: usize,
}

const fn default_otlp_limit() -> usize {
    500
}

async fn get_otlp_traces(
    State(state): State<ObsState>,
    Query(q): Query<OtlpQuery>,
) -> Result<Json<Value>, ObsHttpError> {
    let task_filter = (!q.task_id.is_empty()).then_some(q.task_id.as_str());
    let corr_filter = (!q.correlation_id.is_empty()).then_some(q.correlation_id.as_str());
    let graph = build_causation_graph(
        &state.broker,
        &q.namespace,
        task_filter,
        corr_filter,
        q.limit,
    )
    .await?;
    let svc = if q.service_name.is_empty() {
        "chaski-broker"
    } else {
        q.service_name.as_str()
    };
    Ok(Json(causation_graph_to_otlp_json(&graph, svc)))
}

#[derive(Debug, Deserialize)]
struct OtlpPushBody {
    endpoint: String,
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    task_id: String,
    #[serde(default)]
    correlation_id: String,
    #[serde(default)]
    service_name: String,
    #[serde(default = "default_otlp_limit")]
    limit: usize,
}

async fn push_otlp_traces(
    State(state): State<ObsState>,
    Json(body): Json<OtlpPushBody>,
) -> Result<Response, ObsHttpError> {
    let client = state
        .egress
        .client_for(&body.endpoint, std::time::Duration::from_secs(10))
        .await
        .map_err(|v| ObsHttpError(BrokerError::InvalidArgument(v.to_string())))?;
    let task_filter = (!body.task_id.is_empty()).then_some(body.task_id.as_str());
    let corr_filter = (!body.correlation_id.is_empty()).then_some(body.correlation_id.as_str());
    let graph = build_causation_graph(
        &state.broker,
        &body.namespace,
        task_filter,
        corr_filter,
        body.limit,
    )
    .await?;
    let svc = if body.service_name.is_empty() {
        "chaski-broker"
    } else {
        body.service_name.as_str()
    };
    let payload = causation_graph_to_otlp_json(&graph, svc);
    match client.post(&body.endpoint).json(&payload).send().await {
        Ok(resp) => {
            let status_code = resp.status().as_u16();
            Ok((
                StatusCode::OK,
                Json(json!({
                    "exported_spans": graph.nodes.len(),
                    "endpoint": body.endpoint,
                    "collector_status": status_code,
                })),
            )
                .into_response())
        }
        Err(e) => Ok((
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": format!("OTLP push failed: {e}") })),
        )
            .into_response()),
    }
}

#[derive(Debug, Deserialize)]
struct AuditExportQuery {
    #[serde(default)]
    namespace: String,
    #[serde(default = "default_audit_stream")]
    stream: String,
    #[serde(default = "default_from_seq")]
    from_seq: u64,
    /// Everything when absent.
    #[serde(default)]
    limit: Option<usize>,
}

fn default_audit_stream() -> String {
    "_sys.audit.llm".to_owned()
}

async fn export_audit_ndjson(
    State(state): State<ObsState>,
    Query(q): Query<AuditExportQuery>,
) -> Result<Response, ObsHttpError> {
    let scan = state
        .broker
        .scan_events(&q.namespace, &q.stream, |_| q.from_seq)
        .await?;
    Ok(crate::ndjson::export(
        Arc::clone(&state.broker),
        scan,
        q.limit,
        event_ndjson,
    ))
}

struct ObsHttpError(BrokerError);

impl From<BrokerError> for ObsHttpError {
    fn from(value: BrokerError) -> Self {
        Self(value)
    }
}

impl IntoResponse for ObsHttpError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            BrokerError::StreamNotFound { .. } => StatusCode::NOT_FOUND,
            BrokerError::InvalidArgument(_) => StatusCode::BAD_REQUEST,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, Json(json!({ "error": self.0.to_string() }))).into_response()
    }
}
