//! Native **`AsyncAPI` 3.0** (`#152`) and **LLMAPI / `llms.txt`** (`#153`) discovery & import endpoints.
//!
//! Completes the contract & discovery triad alongside `OpenAPI` 3.1 (`/openapi.json`):
//! - `GET /asyncapi.json` & `GET /v1/asyncapi` — Dynamic `AsyncAPI` 3.0.0 specification of active streams & schemas
//! - `POST /v1/asyncapi/import` — Import an `AsyncAPI` 3.0 (or 2.x) JSON spec to provision streams & JSON Schemas
//! - `GET /llmapi.json` & `GET /v1/llmapi` — Unified machine-readable LLM/Agent capability manifest
//! - `GET /llms.txt` — Compact `llms.txt` Markdown discovery index for LLMs and autonomous agents
//! - `GET /llms-full.txt` — Detailed `llms-full.txt` Markdown reference with schemas, MCP tools & examples

use std::fmt::Write as _;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_agents::{AgentRegistry, PromptRegistry};
use chaski_auth::SecurityManager;
use chaski_core::{Broker, BrokerError, normalize_namespace, now_ns};
use chaski_db::ChaskiDb;
use chaski_gateway_mcp::{JsonRpcRequest, McpGateway, RequestContext};
use chaski_log::StreamConfig;
use chaski_schema::{ContractMetadata, SchemaRegistry, SchemaType};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

#[derive(Clone)]
struct DiscoveryState {
    broker: Arc<Broker>,
    schemas: Arc<SchemaRegistry>,
    agents: Arc<AgentRegistry>,
    prompts: Arc<PromptRegistry>,
    chaskidb: Arc<ChaskiDb>,
    mcp: Arc<McpGateway>,
    security: Arc<SecurityManager>,
}

/// How a client proves its identity, as shown in the discovery documents.
const AUTHENTICATION: &str = "Send `Authorization: Bearer <credential>` with an API key, a JWT or \
     a stream grant. Required on every protocol once enforcement is on.";

/// Builds the `AsyncAPI` 3.0, LLMAPI, `llms.txt`, `AGENTS.md`, and `AgBOM` Axum router.
#[allow(clippy::too_many_arguments)]
pub fn build_discovery_router(
    broker: Arc<Broker>,
    schemas: Arc<SchemaRegistry>,
    agents: Arc<AgentRegistry>,
    prompts: Arc<PromptRegistry>,
    chaskidb: Arc<ChaskiDb>,
    mcp: Arc<McpGateway>,
    security: Arc<SecurityManager>,
) -> Router {
    let state = DiscoveryState {
        broker,
        schemas,
        agents,
        prompts,
        chaskidb,
        mcp,
        security,
    };

    Router::new()
        .route("/asyncapi.json", get(get_asyncapi_spec))
        .route("/v1/asyncapi", get(get_asyncapi_spec))
        .route("/v1/asyncapi/import", post(import_asyncapi_spec))
        .route("/llmapi.json", get(get_llmapi_spec))
        .route("/v1/llmapi", get(get_llmapi_spec))
        .route("/llms.txt", get(get_llms_txt))
        .route("/llms-full.txt", get(get_llms_full_txt))
        .route("/AGENTS.md", get(get_agents_md))
        .route("/agbom.json", get(get_fleet_agbom))
        .route("/admin/v1/agents/{id}/agbom", get(get_agent_agbom))
        .with_state(state)
}

#[derive(Debug, Default, Deserialize)]
struct SpecQuery {
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    include_system: bool,
}

#[derive(Debug, Serialize)]
struct AsyncApiImportReport {
    asyncapi_version: String,
    namespace: String,
    streams_created: Vec<String>,
    streams_existing: Vec<String>,
    schemas_registered: Vec<String>,
}

fn host_from_headers(headers: &HeaderMap) -> String {
    headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or("127.0.0.1:8080")
        .to_owned()
}

fn sanitize_channel_to_stream(raw: &str) -> String {
    let trimmed = raw.trim().trim_matches('/');
    let replaced = trimmed.replace(['/', ' '], ".");
    if replaced.is_empty() {
        "events".to_owned()
    } else {
        replaced
    }
}

fn channel_payload(name: &str, component_schemas: &Map<String, Value>) -> Value {
    let value_subject = format!("{name}-value");
    if component_schemas.contains_key(&value_subject) {
        json!({ "$ref": format!("#/components/schemas/{value_subject}") })
    } else {
        json!({ "type": "object", "additionalProperties": true })
    }
}

#[allow(clippy::too_many_lines)]
async fn get_asyncapi_spec(
    policy: crate::schema_governance::Policy,
    State(state): State<DiscoveryState>,
    Query(query): Query<SpecQuery>,
    headers: HeaderMap,
) -> Json<Value> {
    let ns = normalize_namespace(&query.namespace);
    let host = host_from_headers(&headers);
    let streams = state.broker.list_streams(&ns).await.unwrap_or_default();
    let subjects = state.schemas.list_subjects(false).unwrap_or_default();

    let (mut channels, mut operations) = (Map::new(), Map::new());
    let mut component_schemas = Map::new();

    for subject in &subjects {
        if let Ok(latest) = state.schemas.get_latest(subject) {
            let parsed = serde_json::from_str::<Value>(&latest.schema)
                .unwrap_or_else(|_| json!({ "type": "string", "x-raw-schema": latest.schema }));
            component_schemas.insert(subject.clone(), parsed);
        }
    }

    for stream in &streams {
        let name = &stream.meta.config.name;
        if !query.include_system && name.starts_with("_sys.") {
            continue;
        }
        let payload_ref = channel_payload(name, &component_schemas);
        let msg_name = format!("{name}Event");
        channels.insert(
            name.clone(),
            json!({
                "x-chaski-partitions": stream.meta.config.partitions,
                "x-chaski-retention-max-age-ms":stream.meta.config.retention_max_age_ms,
                "x-chaski-retention-max-bytes":stream.meta.config.retention_max_bytes,
                "x-chaski-compaction":stream.meta.config.compaction_enabled,
                "x-chaski-stream-id": stream.meta.stream_id,
                "x-chaski-encrypted": stream.meta.config.encrypted,
                "address": format!("/v1/namespaces/{ns}/streams/{name}/events"),
                "description": format!("Chaski durable stream '{name}' (partitions={}, schemaless={})", stream.meta.config.partitions, stream.meta.config.schemaless),
                "messages": {
                    msg_name.clone(): {
                        "name": msg_name,
                        "contentType": "application/json",
                        "payload": payload_ref,
                    }
                }
            }),
        );

        let safe_op = name.replace(['.', '-', '/'], "_");
        operations.insert(
            format!("publish_{safe_op}"),
            json!({
                "action": "send",
                "channel": { "$ref": format!("#/channels/{name}") },
                "summary": format!("Publish CloudEvents to stream '{name}'"),
            }),
        );
        operations.insert(
            format!("subscribe_{safe_op}"),
            json!({
                "action": "receive",
                "channel": { "$ref": format!("#/channels/{name}") },
                "summary": format!("Consume or tail CloudEvents from stream '{name}'"),
            }),
        );
    }

    Json(json!({
        "x-chaski-operational-controls": operational_controls(),
        "x-chaski-schema-governance":crate::schema_governance::capabilities(&policy),
        "asyncapi": "3.0.0",
        "info": {
            "title": "Chaski Event-Driven Agentic Broker",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "Dynamic AsyncAPI 3.0.0 specification generated from live Chaski streams and Schema Registry subjects.",
            "license": {
                "name": "Apache-2.0",
                "url": "https://www.apache.org/licenses/LICENSE-2.0"
            }
        },
        "defaultContentType": "application/json",
        "servers": {
            "http": {
                "host": host,
                "protocol": "http",
                "description": "Chaski HTTP / SSE event gateway",
                "security": [{ "$ref": "#/components/securitySchemes/bearer" }]
            },
            "websocket": {
                "host": host,
                "protocol": "ws",
                "description": "Chaski live WebSocket tail gateway",
                "security": [{ "$ref": "#/components/securitySchemes/bearer" }]
            },
            "grpc": {
                "host": "127.0.0.1:50051",
                "protocol": "grpc",
                "description": "Chaski native tonic gRPC streaming broker",
                "security": [{ "$ref": "#/components/securitySchemes/bearer" }]
            }
        },
        "channels": channels,
        "operations": operations,
        "components": {
            "schemas": component_schemas,
            "securitySchemes": {
                "bearer": { "type": "http", "scheme": "bearer", "description": AUTHENTICATION }
            }
        }
    }))
}

async fn review_import(
    gate: &crate::schema_governance::Governance,
    registry: &SchemaRegistry,
    doc: &Value,
) -> Result<(), Response> {
    let mut schemas = std::collections::BTreeMap::new();
    if let Some(components) = doc
        .pointer("/components/schemas")
        .and_then(Value::as_object)
    {
        schemas.extend(
            components
                .iter()
                .map(|(name, value)| (name.clone(), value.clone())),
        );
    }
    if let Some(channels) = doc.get("channels").and_then(Value::as_object) {
        for (key, chan) in channels {
            if let Some(raw) = extract_channel_payload_schema(chan) {
                let name = chan
                    .get("x-chaski-stream")
                    .and_then(Value::as_str)
                    .map_or_else(|| sanitize_channel_to_stream(key), str::to_owned);
                if schemas
                    .insert(format!("{name}-value"), raw.clone())
                    .is_some_and(|old| old != raw)
                {
                    return Err(
                        (StatusCode::CONFLICT, "duplicate schema in import").into_response()
                    );
                }
            }
        }
    }
    if schemas.len() > 32 {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            "split governed imports into at most 32 schemas",
        )
            .into_response());
    }
    for (subject, schema) in schemas {
        gate.review(
            registry,
            &subject,
            SchemaType::Json,
            &schema.to_string(),
            &ContractMetadata::default(),
            &Value::Null,
        )
        .await?;
    }
    Ok(())
}

fn import_version(doc: &Value) -> Result<&str, Response> {
    let Some(version) = doc.get("asyncapi").and_then(Value::as_str) else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "missing required 'asyncapi' version field" })),
        )
            .into_response());
    };
    if !version.starts_with("2.") && !version.starts_with("3.") {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("unsupported asyncapi version '{version}' (expected 2.x or 3.x)") })),
        )
            .into_response());
    }

    Ok(version)
}

async fn import_asyncapi_spec(
    policy: crate::schema_governance::Policy,
    State(state): State<DiscoveryState>,
    Query(query): Query<SpecQuery>,
    Json(doc): Json<Value>,
) -> Result<(StatusCode, Json<AsyncApiImportReport>), Response> {
    let version = import_version(&doc)?;
    let ns = normalize_namespace(&query.namespace);
    let _guard = crate::schema_governance::begin(&policy, None)?;
    if let Some(gate) = &policy {
        review_import(gate, &state.schemas, &doc).await?;
    }
    let mut streams_created = Vec::new();
    let mut streams_existing = Vec::new();
    let mut schemas_registered = Vec::new();

    // 1. Register component schemas (if present)
    if let Some(schemas_obj) = doc
        .pointer("/components/schemas")
        .and_then(Value::as_object)
    {
        for (schema_name, schema_val) in schemas_obj {
            if let Ok(raw) = serde_json::to_string(schema_val)
                && state
                    .schemas
                    .register(
                        schema_name,
                        SchemaType::Json,
                        &raw,
                        Vec::new(),
                        ContractMetadata::default(),
                    )
                    .is_ok()
            {
                schemas_registered.push(schema_name.clone());
            }
        }
    }

    // 2. Provision streams from `channels` (supports AsyncAPI 3.0 & 2.x)
    if let Some(channels_obj) = doc.get("channels").and_then(Value::as_object) {
        for (chan_key, chan_def) in channels_obj {
            let stream_name = chan_def
                .get("x-chaski-stream")
                .and_then(Value::as_str)
                .map_or_else(|| sanitize_channel_to_stream(chan_key), str::to_owned);

            let has_inline_payload = extract_channel_payload_schema(chan_def).is_some();
            let mut cfg = StreamConfig::new(ns.clone(), stream_name.clone());
            cfg.schemaless = !has_inline_payload;
            if let Some(parts) = chan_def
                .get("x-chaski-partitions")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok())
            {
                cfg.partitions = parts.clamp(1, 64);
            }

            match state.broker.create_stream(cfg) {
                Ok(_) => streams_created.push(stream_name.clone()),
                Err(BrokerError::StreamAlreadyExists { .. }) => {
                    streams_existing.push(stream_name.clone());
                }
                Err(e) => {
                    return Err((
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "error": format!("failed to provision stream '{stream_name}': {e}") })),
                    )
                        .into_response());
                }
            }

            // Register first inline JSON Schema payload on `{stream}-value` if present
            if let Some(payload_schema) = extract_channel_payload_schema(chan_def)
                && let Ok(raw) = serde_json::to_string(&payload_schema)
            {
                let subject = format!("{stream_name}-value");
                if state
                    .schemas
                    .register(
                        &subject,
                        SchemaType::Json,
                        &raw,
                        Vec::new(),
                        ContractMetadata::default(),
                    )
                    .is_ok()
                {
                    schemas_registered.push(subject);
                }
            }
        }
    }

    Ok((
        StatusCode::OK,
        Json(AsyncApiImportReport {
            asyncapi_version: version.to_owned(),
            namespace: ns,
            streams_created,
            streams_existing,
            schemas_registered,
        }),
    ))
}

fn extract_channel_payload_schema(chan_def: &Value) -> Option<Value> {
    // AsyncAPI 3.0: channels.<name>.messages.<msg>.payload
    if let Some(messages) = chan_def.get("messages").and_then(Value::as_object) {
        for msg in messages.values() {
            if let Some(payload) = msg.get("payload")
                && payload.is_object()
                && payload.get("$ref").is_none()
            {
                return Some(payload.clone());
            }
        }
    }
    // AsyncAPI 2.x: channels.<name>.publish/subscribe.message.payload
    for op in ["publish", "subscribe"] {
        if let Some(payload) = chan_def.pointer(&format!("/{op}/message/payload"))
            && payload.is_object()
            && payload.get("$ref").is_none()
        {
            return Some(payload.clone());
        }
    }
    None
}

async fn fetch_mcp_tools(mcp: &McpGateway) -> Vec<Value> {
    let req = JsonRpcRequest {
        jsonrpc: "2.0".to_owned(),
        id: Some(json!("llmapi-tools-list")),
        method: "tools/list".to_owned(),
        params: Some(json!({})),
    };
    let resp = mcp.handle_rpc(RequestContext::default(), req).await;
    resp.result
        .and_then(|r| r.get("tools").and_then(Value::as_array).cloned())
        .unwrap_or_default()
}

async fn get_llmapi_spec(
    policy: crate::schema_governance::Policy,
    State(state): State<DiscoveryState>,
    Query(query): Query<SpecQuery>,
    headers: HeaderMap,
) -> Json<Value> {
    let ns = normalize_namespace(&query.namespace);
    let host = host_from_headers(&headers);
    let base = format!("http://{host}");

    let streams = state.broker.list_streams(&ns).await.unwrap_or_default();
    let subjects = state.schemas.list_subjects(false).unwrap_or_default();
    let agents = state.agents.list(&ns).await;
    let prompts = state.prompts.list(&ns).await;
    let canaries = state.agents.list_canary_policies().await;
    let tools = fetch_mcp_tools(&state.mcp).await;
    let egress = state.security.egress_policy().await;
    let guardrails = state.security.guardrail_policy().await;

    let channels: Vec<Value> = streams
        .iter()
        .filter(|s| query.include_system || !s.meta.config.name.starts_with("_sys."))
        .map(|s| {
            let name = &s.meta.config.name;
            let value_subject = format!("{name}-value");
            json!({
                "stream": name,
                "consumer_offsets_endpoint":format!("/admin/v1/streams/{ns}/{name}/consumers"),
                "retention_max_age_ms":s.meta.config.retention_max_age_ms,
                "retention_max_bytes":s.meta.config.retention_max_bytes,
                "compaction_enabled":s.meta.config.compaction_enabled,
                "namespace": s.meta.config.namespace,
                "partitions": s.meta.config.partitions,
                "stream_id": s.meta.stream_id,
                "encrypted": s.meta.config.encrypted,
                "schemaless": s.meta.config.schemaless,
                "schema_subject": subjects.iter().find(|sub| *sub == &value_subject),
                "publish_endpoint": format!("/v1/namespaces/{ns}/streams/{name}/events"),
                "read_endpoint": format!("/v1/namespaces/{ns}/streams/{name}/events"),
            })
        })
        .collect();

    Json(json!({
        "schema_governance":crate::schema_governance::capabilities(&policy),
        "operational_controls": operational_controls(),
        "llmapi": "1.0.0",
        "info": {
            "name": "Chaski",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "Self-hosted Event-Driven Agentic Architecture (EDAA) broker for AI agents.",
            "base_url": base,
        },
        "specs": {
            "openapi": format!("{base}/openapi.json"),
            "openapi_docs": format!("{base}/docs"),
            "asyncapi": format!("{base}/asyncapi.json"),
            "asyncapi_import": format!("{base}/v1/asyncapi/import"),
            "llms_txt": format!("{base}/llms.txt"),
            "llms_full_txt": format!("{base}/llms-full.txt"),
            "a2a_agent_card": format!("{base}/.well-known/agent-card.json"),
            "mcp_endpoint": format!("{base}/mcp"),
            "web_console": format!("{base}/ui"),
        },
        "channels": channels,
        "tools": tools,
        "agents": agents,
        "prompts": prompts,
        "canary_policies": canaries,
        "security": {
            "auth_enforce_mode": state.security.is_enforcing(),
            "authentication": AUTHENTICATION,
            "egress_firewall": egress,
            "dataplane_guardrails": guardrails,
        },
    }))
}

async fn get_llms_txt(
    policy: crate::schema_governance::Policy,
    State(state): State<DiscoveryState>,
    Query(query): Query<SpecQuery>,
    headers: HeaderMap,
) -> Response {
    let ns = normalize_namespace(&query.namespace);
    let base = format!("http://{}", host_from_headers(&headers));
    let streams = state.broker.list_streams(&ns).await.unwrap_or_default();
    let agents = state.agents.list(&ns).await;
    let tools = fetch_mcp_tools(&state.mcp).await;

    let mut md = String::new();
    let _ = writeln!(md, "# Chaski (v{})", env!("CARGO_PKG_VERSION"));
    describe_controls(&mut md, &policy);
    let _ = writeln!(
        md,
        "\n> Self-hosted, single-binary Rust event broker built for AI agents (Event-Driven Agentic Architecture).\n"
    );
    let _ = writeln!(md, "## Machine-Readable Discovery Contracts");
    let _ = writeln!(
        md,
        "- [OpenAPI 3.1 Spec]({base}/openapi.json): REST control plane & data plane API"
    );
    let _ = writeln!(
        md,
        "- [AsyncAPI 3.0 Spec]({base}/asyncapi.json): Event streams, channels & schemas"
    );
    let _ = writeln!(
        md,
        "- [LLMAPI 1.0 Manifest]({base}/llmapi.json): Unified tools, agents, channels & security manifest"
    );
    let _ = writeln!(
        md,
        "- [Full LLM Reference]({base}/llms-full.txt): Detailed schemas, MCP tool catalog & curl examples"
    );
    let _ = writeln!(
        md,
        "- [A2A v1.0 Agent Card]({base}/.well-known/agent-card.json): Agent-to-Agent discovery card"
    );
    let _ = writeln!(
        md,
        "- [MCP 2026-07-28 Endpoint]({base}/mcp): JSON-RPC 2.0 tool execution ({} tools available)",
        tools.len()
    );
    let _ = writeln!(md, "\n## Active Streams (namespace: `{ns}`)");

    md.push_str("Read partition lag via GET /admin/v1/streams/{ns}/{name}/consumers. PATCH the stream to grow partitions only after draining keyed producers. POST to consumers to seek an inactive group.\n");
    let user_streams: Vec<_> = streams
        .iter()
        .filter(|s| query.include_system || !s.meta.config.name.starts_with("_sys."))
        .collect();
    if user_streams.is_empty() {
        let _ = writeln!(
            md,
            "- _(no user streams provisioned yet — POST `{base}/admin/v1/streams` or `{base}/v1/asyncapi/import`)_"
        );
    } else {
        for s in user_streams {
            let _ = writeln!(
                md,
                "- `{}` (partitions: {}, schemaless: {}) — POST `{base}/v1/namespaces/{ns}/streams/{}/events`",
                s.meta.config.name,
                s.meta.config.partitions,
                s.meta.config.schemaless,
                s.meta.config.name
            );
        }
    }

    let _ = writeln!(md, "\n## Registered Agents ({})", agents.len());
    for a in &agents {
        let caps: Vec<&str> = a.capabilities.iter().map(|c| c.name.as_str()).collect();
        let _ = writeln!(
            md,
            "- `{}` ({}) — capabilities: [{}]",
            a.agent_id,
            a.name,
            caps.join(", ")
        );
    }

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/markdown; charset=utf-8")],
        md,
    )
        .into_response()
}

/// Dynamic AAIF-standard `AGENTS.md` describing how autonomous agents should interact
/// with this running Chaski node (protocols, safety guardrails, discovery specs & tools).
async fn get_agents_md(
    policy: crate::schema_governance::Policy,
    State(state): State<DiscoveryState>,
    Query(query): Query<SpecQuery>,
    headers: HeaderMap,
) -> Response {
    let ns = normalize_namespace(&query.namespace);
    let base = format!("http://{}", host_from_headers(&headers));
    let tools = fetch_mcp_tools(&state.mcp).await;
    let agents = state.agents.list(&ns).await;
    let db_stats = state.chaskidb.stats().await;
    let egress = state.security.egress_policy().await;
    let guardrails = state.security.guardrail_policy().await;

    let mut md = String::new();
    let _ = writeln!(
        md,
        "# AGENTS.md — Chaski Runtime (v{})\n",
        env!("CARGO_PKG_VERSION")
    );
    describe_controls(&mut md, &policy);
    let _ = writeln!(
        md,
        "This is a live **Chaski** Event-Driven Agentic Architecture (EDAA) node.\nRead lag via GET /admin/v1/streams/{{ns}}/{{name}}/consumers. Seek and partition growth require operator authorization. Preserve correlation_id and set causation_id to the triggering event ID.\n"
    );
    let _ = writeln!(
        md,
        "## Standard Discovery Endpoints (AAIF / OpenAPI / AsyncAPI / CSA)"
    );
    let _ = writeln!(
        md,
        "- **MCP `2026-07-28`**: `POST {base}/mcp` ({} tools)",
        tools.len()
    );
    let _ = writeln!(
        md,
        "- **A2A `v1.0` Agent Card**: `GET {base}/.well-known/agent-card.json`"
    );
    let _ = writeln!(
        md,
        "- **OpenAPI 3.1**: `GET {base}/openapi.json` (Explorer: `{base}/docs`)"
    );
    let _ = writeln!(
        md,
        "- **AsyncAPI 3.0**: `GET {base}/asyncapi.json` (Import: `POST {base}/v1/asyncapi/import`)"
    );
    let _ = writeln!(
        md,
        "- **LLMAPI 1.0**: `GET {base}/llmapi.json` (`llms.txt`: `{base}/llms.txt`)"
    );
    let _ = writeln!(md, "- **Authentication**: {AUTHENTICATION}");
    let _ = writeln!(
        md,
        "- **Agent Bill of Materials (`AgBOM`)**: `GET {base}/agbom.json`"
    );
    let _ = writeln!(
        md,
        "- **ChaskiDB (Vector HNSW + GraphRAG)**: `POST {base}/v1/db/rag` ({} nodes, {} edges)\n",
        db_stats.total_nodes, db_stats.total_edges
    );

    let _ = writeln!(
        md,
        "## Active Runtime Safety & Security Controls (OWASP Agentic Top 10)"
    );
    let _ = writeln!(
        md,
        "- AuthN/RBAC enforce mode: `{}`",
        state.security.is_enforcing()
    );
    let _ = writeln!(
        md,
        "- SSRF Egress Firewall: `enabled={}`, `allow_private_ips={}`, `require_https={}`",
        egress.enabled, egress.allow_private_ips, egress.require_https
    );
    let _ = writeln!(
        md,
        "- Data-Plane Secret Guardrail: `{:?}` | Prompt Injection Guardrail: `{:?}`",
        guardrails.secret_mode, guardrails.prompt_injection_mode
    );
    let _ = writeln!(md, "- Registered Agents in `{ns}`: {}", agents.len());

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/markdown; charset=utf-8")],
        md,
    )
        .into_response()
}

/// Fleet-wide **Agent Bill of Materials (`AgBOM`)** aligned with CSA / OWASP Agentic standards.
async fn get_fleet_agbom(
    policy: crate::schema_governance::Policy,
    State(state): State<DiscoveryState>,
    Query(query): Query<SpecQuery>,
) -> Json<Value> {
    let ns = normalize_namespace(&query.namespace);
    let agents = state.agents.list(&ns).await;
    let prompts = state.prompts.list(&ns).await;
    let tools = fetch_mcp_tools(&state.mcp).await;
    let streams = state.broker.list_streams(&ns).await.unwrap_or_default();
    let db_stats = state.chaskidb.stats().await;
    let egress = state.security.egress_policy().await;
    let guardrails = state.security.guardrail_policy().await;

    let tool_names: Vec<String> = tools
        .iter()
        .filter_map(|t| t.get("name").and_then(Value::as_str).map(str::to_owned))
        .collect();

    let stream_names: Vec<String> = streams
        .iter()
        .filter(|s| !s.meta.config.name.starts_with("_sys."))
        .map(|s| s.meta.config.name.clone())
        .collect();

    Json(json!({
        "schema_governance":crate::schema_governance::capabilities(&policy),
        "operational_controls": operational_controls(),
        "agbom_version": "1.0.0",
        "generated_at_ns": now_ns(),
        "broker_version": env!("CARGO_PKG_VERSION"),
        "namespace": ns,
        "standards": ["AAIF-MCP-2026-07-28", "AAIF-A2A-1.0", "AAIF-AGENTS.md", "AsyncAPI-3.0", "OpenAPI-3.1", "OWASP-Agentic-Top10"],
        "agents": agents,
        "prompts": prompts,
        "mcp_tools": tool_names,
        "streams": stream_names,
        "stream_operations":{"consumer_offsets":"GET /admin/v1/streams/{ns}/{name}/consumers","seek":"POST /admin/v1/streams/{ns}/{name}/consumers","grow":"PATCH /admin/v1/streams/{ns}/{name}"},
        "knowledge_store": {
            "engine": "ChaskiDB (redb + HNSW v2 + Bi-Temporal GraphRAG)",
            "total_nodes": db_stats.total_nodes,
            "total_edges": db_stats.total_edges,
            "hnsw_vectors": db_stats.hnsw_vectors,
        },
        "security_controls": {
            "auth_enforce_mode": state.security.is_enforcing(),
            "egress_firewall": egress,
            "dataplane_guardrails": guardrails,
        }
    }))
}

/// Per-agent **Agent Bill of Materials (`AgBOM`)** (`GET /admin/v1/agents/{id}/agbom`).
async fn get_agent_agbom(
    State(state): State<DiscoveryState>,
    Path(agent_id): Path<String>,
    Query(query): Query<SpecQuery>,
) -> Result<Json<Value>, Response> {
    let ns = normalize_namespace(&query.namespace);
    let agents = state.agents.list(&ns).await;
    let Some(agent) = agents.into_iter().find(|a| a.agent_id == agent_id) else {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("agent '{agent_id}' not found in namespace '{ns}'") })),
        )
            .into_response());
    };

    let prompts = state.prompts.list(&ns).await;
    let tools = fetch_mcp_tools(&state.mcp).await;
    let tool_names: Vec<String> = tools
        .iter()
        .filter_map(|t| t.get("name").and_then(Value::as_str).map(str::to_owned))
        .collect();
    let egress = state.security.egress_policy().await;
    let guardrails = state.security.guardrail_policy().await;

    Ok(Json(json!({
        "operational_controls": operational_controls(),
        "agbom_version": "1.0.0",
        "generated_at_ns": now_ns(),
        "namespace": ns,
        "agent": agent,
        "available_prompts": prompts,
        "available_mcp_tools": tool_names,
        "security_controls": {
            "auth_enforce_mode": state.security.is_enforcing(),
            "egress_firewall": egress,
            "dataplane_guardrails": guardrails,
        }
    })))
}

async fn get_llms_full_txt(
    State(state): State<DiscoveryState>,
    Query(query): Query<SpecQuery>,
    headers: HeaderMap,
) -> Response {
    let ns = normalize_namespace(&query.namespace);
    let base = format!("http://{}", host_from_headers(&headers));
    let tools = fetch_mcp_tools(&state.mcp).await;
    let subjects = state.schemas.list_subjects(false).unwrap_or_default();

    let mut md = String::new();
    let _ = writeln!(
        md,
        "# Chaski Full LLM Reference (v{})\n",
        env!("CARGO_PKG_VERSION")
    );
    let _ = writeln!(md, "Base URL: `{base}` | Namespace: `{ns}`\n");

    let _ = writeln!(md, "## Quickstart Commands");
    let _ = writeln!(md, "```bash");
    let _ = writeln!(md, "# Publish an event");
    let _ = writeln!(
        md,
        "curl -X POST {base}/v1/namespaces/{ns}/streams/tasks/events -H 'Content-Type: application/json' -d '{{\"event_type\":\"task.created\",\"payload\":{{\"goal\":\"triage\"}}}}'"
    );
    let _ = writeln!(md, "\n# Call an MCP tool");
    let _ = writeln!(
        md,
        "curl -X POST {base}/mcp -H 'Content-Type: application/json' -d '{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\",\"params\":{{}}}}'"
    );
    let _ = writeln!(md, "\n# Export AsyncAPI 3.0 spec");
    let _ = writeln!(md, "curl {base}/asyncapi.json");
    let _ = writeln!(md, "```\n");

    let _ = writeln!(md, "## MCP Tools Catalog ({})", tools.len());
    for tool in &tools {
        let name = tool
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let desc = tool
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("");
        let _ = writeln!(md, "- **`{name}`**: {desc}");
    }

    let _ = writeln!(md, "\n## Registered Schemas ({})", subjects.len());
    for sub in &subjects {
        if let Ok(latest) = state.schemas.get_latest(sub) {
            let _ = writeln!(
                md,
                "### `{sub}` (v{}, {:?})",
                latest.version, latest.schema_type
            );
            let _ = writeln!(md, "```json\n{}\n```", latest.schema);
        }
    }

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/markdown; charset=utf-8")],
        md,
    )
        .into_response()
}

fn operational_controls() -> Value {
    json!({"pricing":"/admin/v1/ai/pricing","unit":"micro-USD per million input or output tokens",
        "native_delivery_if_enabled":"/admin/v1/agents/subscriptions/deliver",
        "subscription_matchers":["hash-cosine-256-v1","external-cosine-v1:{model}:{revision}:{dimensions}"],
        "ack_audit_if_enabled":"/admin/v1/streams/{ns}/{name}/ack-receipt",
        "stream_access_if_enabled":"/admin/v1/streams/{ns}/{name}/access",
        "encrypted_by_default":false, "encrypted_event_type":"chaski.sealed.v1"})
}

fn describe_controls(md: &mut String, policy: &crate::schema_governance::Policy) {
    let _ = writeln!(
        md,
        "Schema governance for POST /subjects/{{subject}}/versions — {}\n\nOperational controls — {}\n",
        crate::schema_governance::capabilities(policy),
        operational_controls()
    );
}
