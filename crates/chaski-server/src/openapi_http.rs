//! Embedded `OpenAPI` 3.1.0 specification (`GET /openapi.json`) and air-gap-ready
//! interactive API Explorer (`GET /docs`).

use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};

/// Builds the `/openapi.json` and `/docs` router.
pub fn build_openapi_router() -> Router {
    Router::new()
        .route("/openapi.json", get(openapi_spec))
        .route("/docs", get(interactive_docs))
}

fn add_op(
    paths: &mut serde_json::Map<String, Value>,
    path: &str,
    method: &str,
    tag: &str,
    summary: &str,
    status: &str,
) {
    let entry = paths
        .entry(path.to_owned())
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    if let Some(obj) = entry.as_object_mut() {
        let parameters: Vec<_> = path
            .split('{')
            .skip(1)
            .filter_map(|part| part.split_once('}'))
            .map(|(name, _)| {
                json!({
                    "name": name, "in": "path", "required": true, "schema": {"type": "string"}
                })
            })
            .collect();
        obj.insert(
            method.to_owned(),
            json!({
                "tags": [tag],
                "parameters": parameters,
                "summary": summary,
                "responses": { status: { "description": "OK" } }
            }),
        );
    }
}

#[allow(clippy::too_many_lines)]
async fn openapi_spec() -> Json<Value> {
    let mut paths = serde_json::Map::new();
    let ops = [
        (
            "/healthz",
            "get",
            "Observability & OTLP",
            "Liveness probe",
            "200",
        ),
        (
            "/metrics",
            "get",
            "Observability & OTLP",
            "Prometheus metrics scrape endpoint",
            "200",
        ),
        (
            "/admin/v1/overview",
            "get",
            "Streams & Query",
            "Broker overview & telemetry",
            "200",
        ),
        (
            "/admin/v1/streams",
            "get",
            "Streams & Query",
            "List streams",
            "200",
        ),
        (
            "/admin/v1/streams",
            "post",
            "Streams & Query",
            "Create stream with retention_max_age_ms, retention_max_bytes, compaction_enabled sync_on_publish and optional encrypted envelope enforcement",
            "201",
        ),
        (
            "/admin/v1/streams/{ns}/{name}/access/{id}",
            "delete",
            "Streams & Query",
            "Revoke a stream credential (protected mode)",
            "204",
        ),
        (
            "/admin/v1/streams/{ns}/{name}/access",
            "get",
            "Streams & Query",
            "Inspect stream identity, schema and grants (protected mode)",
            "200",
        ),
        (
            "/admin/v1/streams/{ns}/{name}/access",
            "post",
            "Streams & Query",
            "Issue a scoped stream credential (protected mode)",
            "201",
        ),
        (
            "/admin/v1/streams/{ns}/{name}",
            "patch",
            "Streams & Query",
            "Increase partitions after draining keyed producers",
            "204",
        ),
        (
            "/admin/v1/streams/{ns}/{name}/consumers",
            "get",
            "Streams & Query",
            "Read committed offsets, end offsets and lag by partition",
            "200",
        ),
        (
            "/admin/v1/streams/{ns}/{name}/consumers",
            "post",
            "Streams & Query",
            "Seek inactive group by partition to earliest, latest, sequence or timestamp_ns",
            "200",
        ),
        (
            "/v1/namespaces/{ns}/streams/{stream}/events",
            "get",
            "Streams & Query",
            "Read events from stream",
            "200",
        ),
        (
            "/v1/namespaces/{ns}/streams/{stream}/events",
            "post",
            "Streams & Query",
            "Publish CloudEvent (idempotency hash guard, traceparent & live Event Pipes)",
            "202",
        ),
        (
            "/v1/namespaces/{ns}/streams/{stream}/query",
            "post",
            "Streams & Query",
            "Query stream with envelope filters, nested JSON predicates & group_by",
            "200",
        ),
        (
            "/v1/ingest/webhooks/{source}",
            "post",
            "Streams & Query",
            "HMAC-SHA256 signed native webhook ingest",
            "202",
        ),
        (
            "/subjects/{subject}/versions",
            "post",
            "Schema Registry & CDC",
            "Register a contract under optional security and semantic review",
            "200",
        ),
        (
            "/subjects",
            "get",
            "Schema Registry & CDC",
            "List schema subjects (Confluent-compatible)",
            "200",
        ),
        (
            "/admin/v1/agents",
            "get",
            "Agents, Tasks & HITL",
            "List registered agents",
            "200",
        ),
        (
            "/admin/v1/agents",
            "post",
            "Agents, Tasks & HITL",
            "Register agent card",
            "201",
        ),
        (
            "/admin/v1/agents/route",
            "post",
            "Agents, Tasks & HITL",
            "Route capability with load balancing",
            "200",
        ),
        (
            "/admin/v1/agents/route/semantic",
            "post",
            "Agents, Tasks & HITL",
            "Vector cosine-similarity semantic intent routing",
            "200",
        ),
        (
            "/admin/v1/tasks",
            "get",
            "Agents, Tasks & HITL",
            "List tasks",
            "200",
        ),
        (
            "/admin/v1/tasks",
            "post",
            "Agents, Tasks & HITL",
            "Submit task",
            "201",
        ),
        (
            "/admin/v1/approvals",
            "get",
            "Agents, Tasks & HITL",
            "List HITL approvals",
            "200",
        ),
        (
            "/admin/v1/memory",
            "post",
            "Vector Memory",
            "Upsert long-term semantic memory (audited to _sys.memory)",
            "201",
        ),
        (
            "/admin/v1/memory/search",
            "post",
            "Vector Memory",
            "Hybrid cosine-similarity top-K memory recall",
            "200",
        ),
        (
            "/admin/v1/memory/{id}",
            "get",
            "Vector Memory",
            "Get memory by ID",
            "200",
        ),
        (
            "/admin/v1/memory/{id}",
            "delete",
            "Vector Memory",
            "Delete memory by ID",
            "200",
        ),
        (
            "/admin/v1/schedules",
            "get",
            "Schedules & Pipes",
            "List recurring schedules (_sys.timers)",
            "200",
        ),
        (
            "/admin/v1/schedules",
            "post",
            "Schedules & Pipes",
            "Create recurring schedule (@every / cron)",
            "201",
        ),
        (
            "/admin/v1/pipes",
            "get",
            "Schedules & Pipes",
            "List declarative Event Pipes",
            "200",
        ),
        (
            "/admin/v1/pipes",
            "post",
            "Schedules & Pipes",
            "Create declarative Event Pipe",
            "201",
        ),
        (
            "/admin/v1/sagas",
            "get",
            "Sagas",
            "List event-sourced Sagas (_sys.sagas)",
            "200",
        ),
        (
            "/admin/v1/sagas",
            "post",
            "Sagas",
            "Start new Event-Sourced Saga",
            "201",
        ),
        (
            "/admin/v1/sagas/{id}",
            "get",
            "Sagas",
            "Get Saga state & steps",
            "200",
        ),
        (
            "/admin/v1/dags",
            "get",
            "DAG Workflows",
            "List event-sourced DAG workflows (_sys.dags)",
            "200",
        ),
        (
            "/admin/v1/dags",
            "post",
            "DAG Workflows",
            "Start a new DAG workflow with cycle detection & parallel fan-out",
            "201",
        ),
        (
            "/admin/v1/dags/{id}",
            "get",
            "DAG Workflows",
            "Inspect DAG workflow state, topological order, ready nodes & outputs",
            "200",
        ),
        (
            "/admin/v1/dags/{id}/nodes/{node_id}/start",
            "post",
            "DAG Workflows",
            "Mark a ready DAG node as running",
            "200",
        ),
        (
            "/admin/v1/dags/{id}/nodes/{node_id}/complete",
            "post",
            "DAG Workflows",
            "Complete a DAG node and unlock downstream fan-in nodes",
            "200",
        ),
        (
            "/admin/v1/dags/{id}/nodes/{node_id}/fail",
            "post",
            "DAG Workflows",
            "Fail a DAG node and skip pending downstream nodes",
            "200",
        ),
        (
            "/admin/v1/prompts",
            "get",
            "Prompt Registry",
            "List versioned agent prompts and mutable aliases (_sys.prompts)",
            "200",
        ),
        (
            "/admin/v1/prompts",
            "post",
            "Prompt Registry",
            "Publish a new immutable prompt version with SHA-256 pinning",
            "201",
        ),
        (
            "/admin/v1/prompts/{name}",
            "get",
            "Prompt Registry",
            "Resolve prompt by version number, alias, latest, or sha256 digest",
            "200",
        ),
        (
            "/admin/v1/prompts/{name}/aliases/{alias}",
            "put",
            "Prompt Registry",
            "Promote or roll back a mutable alias (e.g. production) to a version",
            "200",
        ),
        (
            "/admin/v1/prompts/{name}/render",
            "post",
            "Prompt Registry",
            "Render a prompt template with {{variable}} substitution",
            "200",
        ),
        (
            "/v1/db/nodes",
            "get",
            "ChaskiDB (Vector + GraphRAG)",
            "List knowledge graph nodes in a namespace",
            "200",
        ),
        (
            "/v1/db/nodes",
            "post",
            "ChaskiDB (Vector + GraphRAG)",
            "Upsert a vector-indexed, temporally-scoped knowledge graph node",
            "201",
        ),
        (
            "/v1/db/nodes/{id}",
            "get",
            "ChaskiDB (Vector + GraphRAG)",
            "Get a knowledge graph node by ID",
            "200",
        ),
        (
            "/v1/db/nodes/{id}",
            "delete",
            "ChaskiDB (Vector + GraphRAG)",
            "Delete a knowledge graph node and its incident edges",
            "200",
        ),
        (
            "/v1/db/edges",
            "post",
            "ChaskiDB (Vector + GraphRAG)",
            "Upsert a typed, weighted, temporally-scoped relationship edge",
            "201",
        ),
        (
            "/v1/db/search",
            "post",
            "ChaskiDB (Vector + GraphRAG)",
            "Hybrid dense-vector + BM25 search with Reciprocal Rank Fusion (RRF)",
            "200",
        ),
        (
            "/v1/db/traverse",
            "post",
            "ChaskiDB (Vector + GraphRAG)",
            "Temporal N-hop BFS subgraph extraction",
            "200",
        ),
        (
            "/v1/db/path",
            "get",
            "ChaskiDB (Vector + GraphRAG)",
            "Shortest path between two knowledge graph entities",
            "200",
        ),
        (
            "/v1/db/rag",
            "post",
            "ChaskiDB (Vector + GraphRAG)",
            "Hybrid GraphRAG. Use ?compact=true for budgeted JSON lines and omission counts",
            "200",
        ),
        (
            "/admin/v1/agents/subscriptions/deliver",
            "post",
            "Agents, Tasks & HITL",
            "Deliver an authorized, journaled semantic decision when native routing is enabled",
            "200",
        ),
        (
            "/admin/v1/agents/subscriptions/preview",
            "post",
            "Agents, Tasks & HITL",
            "Simulate subscription matching without delivery",
            "200",
        ),
        (
            "/v1/db/revision",
            "get",
            "ChaskiDB (Vector + GraphRAG)",
            "Get committed namespace revision",
            "200",
        ),
        (
            "/v1/db/impact",
            "post",
            "ChaskiDB (Vector + GraphRAG)",
            "Evaluate top-k impact from projected rows, transitions or policy changes",
            "200",
        ),
        (
            "/v1/db/impact/query",
            "post",
            "ChaskiDB (Vector + GraphRAG)",
            "Evaluate top-k impact from filters, sort fields and the properties of the changed entity",
            "200",
        ),
        (
            "/v1/db/stats",
            "get",
            "ChaskiDB (Vector + GraphRAG)",
            "Get ChaskiDB node/edge counts, HNSW vector count & query latency stats",
            "200",
        ),
        (
            "/v1/db/ingest",
            "post",
            "ChaskiDB (Vector + GraphRAG)",
            "Auto-chunk a long document into overlapping Chunk nodes linked via PART_OF & NEXT_CHUNK",
            "201",
        ),
        (
            "/v1/db/edges/{id}/supersede",
            "post",
            "ChaskiDB (Vector + GraphRAG)",
            "Bi-temporal fact superseding (closes valid_to_ns of old edge and links replacement)",
            "200",
        ),
        (
            "/v1/db/merge",
            "post",
            "ChaskiDB (Vector + GraphRAG)",
            "Entity resolution: merge duplicate source node into canonical target node",
            "200",
        ),
        (
            "/v1/db/communities",
            "get",
            "ChaskiDB (Vector + GraphRAG)",
            "Detect knowledge graph communities via weighted Label Propagation",
            "200",
        ),
        (
            "/v1/db/snapshot",
            "get",
            "ChaskiDB (Vector + GraphRAG)",
            "Export ChaskiDB nodes & edges as portable NDJSON snapshot",
            "200",
        ),
        (
            "/v1/db/restore",
            "post",
            "ChaskiDB (Vector + GraphRAG)",
            "Restore ChaskiDB nodes & edges from portable NDJSON snapshot",
            "200",
        ),
        (
            "/v1/db/metrics",
            "get",
            "ChaskiDB (Vector + GraphRAG)",
            "Prometheus exposition metrics for ChaskiDB (also merged into /metrics)",
            "200",
        ),
        (
            "/ai/v1/chat/completions",
            "post",
            "AI Gateway",
            "OpenAI-compatible chat completions with guardrails, budget reservation & semantic cache",
            "200",
        ),
        (
            "/admin/v1/ai/pricing",
            "get",
            "AI Gateway",
            "Read model prices and fallback (*) in micro-USD per million tokens",
            "200",
        ),
        (
            "/admin/v1/ai/pricing",
            "put",
            "AI Gateway",
            "Set model input and output prices or reset to fallback with null",
            "200",
        ),
        (
            "/admin/v1/ai/stats",
            "get",
            "AI Gateway",
            "AI Gateway spend, tokens & circuit breaker stats",
            "200",
        ),
        (
            "/admin/v1/ai/burst",
            "get",
            "AI Gateway",
            "Token-Storm burst circuit breaker status",
            "200",
        ),
        (
            "/mcp",
            "post",
            "MCP & A2A",
            "MCP 2026-07-28 JSON-RPC 2.0 endpoint",
            "200",
        ),
        (
            "/.well-known/agent-card.json",
            "get",
            "MCP & A2A",
            "Signed A2A v1.0 Agent Card discovery",
            "200",
        ),
        (
            "/a2a",
            "post",
            "MCP & A2A",
            "A2A v1.0 JSON-RPC 2.0 endpoint",
            "200",
        ),
        (
            "/admin/v1/auth/audit/verify",
            "get",
            "Security & Audit",
            "Verify tamper-evident _sys.audit.security SHA-256 hash chain",
            "200",
        ),
        (
            "/admin/v1/auth/egress",
            "get",
            "Security & Audit",
            "Get active SSRF & outbound egress firewall policy",
            "200",
        ),
        (
            "/admin/v1/auth/egress",
            "put",
            "Security & Audit",
            "Update SSRF & outbound egress firewall policy at runtime",
            "200",
        ),
        (
            "/admin/v1/auth/egress/check",
            "post",
            "Security & Audit",
            "Dry-run validate an outbound URL against the SSRF egress firewall",
            "200",
        ),
        (
            "/admin/v1/auth/guardrails",
            "get",
            "Security & Audit",
            "Get active data-plane secret redaction & prompt-injection guardrail policy and stats",
            "200",
        ),
        (
            "/admin/v1/auth/guardrails",
            "put",
            "Security & Audit",
            "Update data-plane secret redaction & prompt-injection guardrail policy at runtime",
            "200",
        ),
        (
            "/admin/v1/auth/guardrails/scan",
            "post",
            "Security & Audit",
            "Dry-run scan text for leaked secrets and indirect prompt-injection patterns",
            "200",
        ),
        (
            "/asyncapi.json",
            "get",
            "Discovery & Contracts",
            "Generate live AsyncAPI 3.0.0 specification of active streams and schemas",
            "200",
        ),
        (
            "/v1/asyncapi/import",
            "post",
            "Discovery & Contracts",
            "Import an AsyncAPI 3.0 / 2.x JSON spec to provision streams and schemas",
            "200",
        ),
        (
            "/llmapi.json",
            "get",
            "Discovery & Contracts",
            "Unified LLMAPI 1.0 manifest (MCP tools, agents, channels, schemas & security)",
            "200",
        ),
        (
            "/llms.txt",
            "get",
            "Discovery & Contracts",
            "Compact llms.txt Markdown discovery index for LLMs and autonomous agents",
            "200",
        ),
        (
            "/llms-full.txt",
            "get",
            "Discovery & Contracts",
            "Full llms-full.txt Markdown reference with schemas, MCP tools & curl examples",
            "200",
        ),
        (
            "/AGENTS.md",
            "get",
            "Discovery & Contracts",
            "Dynamic AAIF-standard AGENTS.md runtime guide for autonomous agents",
            "200",
        ),
        (
            "/agbom.json",
            "get",
            "Security & Audit",
            "Fleet-wide Agent Bill of Materials (AgBOM) aligned with CSA & OWASP Agentic Top 10",
            "200",
        ),
        (
            "/admin/v1/agents/{id}/agbom",
            "get",
            "Security & Audit",
            "Per-agent Agent Bill of Materials (AgBOM)",
            "200",
        ),
        (
            "/admin/v1/connectors",
            "get",
            "Chaski Connect",
            "List active stream connectors (ChaskiDB Sink, GraphRAG Enricher, Iceberg/Lance Lakehouse Sink)",
            "200",
        ),
        (
            "/admin/v1/connectors",
            "post",
            "Chaski Connect",
            "Create a declarative stream connector",
            "201",
        ),
        (
            "/admin/v1/connectors/{id}",
            "delete",
            "Chaski Connect",
            "Delete a stream connector",
            "200",
        ),
        (
            "/admin/v1/connectors/{id}/flush",
            "post",
            "Chaski Connect",
            "Write the waiting events of a lakehouse sink now, with an Iceberg/Lance metadata manifest",
            "200",
        ),
        (
            "/admin/v1/wiretaps",
            "get",
            "EIP Patterns",
            "List shadow-mirroring Wire Tap rules",
            "200",
        ),
        (
            "/admin/v1/wiretaps",
            "post",
            "EIP Patterns",
            "Create a Wire Tap shadow-mirror rule (with optional sample_rate)",
            "201",
        ),
        (
            "/admin/v1/wiretaps/{id}",
            "delete",
            "EIP Patterns",
            "Delete a Wire Tap rule",
            "200",
        ),
        (
            "/admin/v1/splitters",
            "get",
            "EIP Patterns",
            "List declarative Message Splitter rules",
            "200",
        ),
        (
            "/admin/v1/splitters",
            "post",
            "EIP Patterns",
            "Create a Message Splitter rule exploding JSON array fields into correlated child events",
            "201",
        ),
        (
            "/admin/v1/splitters/{id}",
            "delete",
            "EIP Patterns",
            "Delete a Message Splitter rule",
            "200",
        ),
        (
            "/v1/priority/{channel}/enqueue",
            "post",
            "EIP Patterns",
            "Enqueue a prioritized item (1..=10) with anti-starvation aging",
            "201",
        ),
        (
            "/v1/priority/{channel}/dequeue",
            "post",
            "EIP Patterns",
            "Dequeue highest effective-priority items (base priority + age boost)",
            "200",
        ),
        (
            "/v1/priority/{channel}/stats",
            "get",
            "EIP Patterns",
            "Get Priority Channel queue depth and max effective priority",
            "200",
        ),
        (
            "/admin/v1/causation",
            "get",
            "Observability & OTLP",
            "Reconstruct event causation DAG",
            "200",
        ),
        (
            "/admin/v1/traces/otlp",
            "get",
            "Observability & OTLP",
            "Export causation traces as OTLP/HTTP JSON (TracesData)",
            "200",
        ),
        (
            "/admin/v1/traces/otlp/push",
            "post",
            "Observability & OTLP",
            "Push OTLP/HTTP traces to an external collector",
            "200",
        ),
        (
            "/admin/v1/audit/export",
            "get",
            "Observability & OTLP",
            "Export any stream as structured NDJSON (application/x-ndjson)",
            "200",
        ),
        (
            "/admin/v1/cluster/status",
            "get",
            "Raft Cluster",
            "Raft node role, term, leader & commit index",
            "200",
        ),
        (
            "/admin/v1/cluster/elect",
            "post",
            "Raft Cluster",
            "Trigger Raft leader election",
            "200",
        ),
        (
            "/admin/v1/cluster/snapshot",
            "post",
            "Raft Cluster",
            "Write a snapshot of this quorum member to its data directory",
            "201",
        ),
        (
            "/admin/v1/cluster/snapshots/{name}/{path}",
            "get",
            "Raft Cluster",
            "Read a file of a snapshot, in parts with a Range header",
            "200",
        ),
        (
            "/admin/v1/windows",
            "get",
            "Patterns & Context",
            "List event coalescing & debounce micro-batching windows",
            "200",
        ),
        (
            "/admin/v1/windows",
            "post",
            "Patterns & Context",
            "Create coalescing window rule",
            "201",
        ),
        (
            "/admin/v1/windows/{id}",
            "delete",
            "Patterns & Context",
            "Delete coalescing window rule",
            "200",
        ),
        (
            "/admin/v1/gathers",
            "get",
            "Patterns & Context",
            "List scatter-gather / fan-in barriers",
            "200",
        ),
        (
            "/admin/v1/gathers",
            "post",
            "Patterns & Context",
            "Open scatter-gather barrier",
            "201",
        ),
        (
            "/admin/v1/gathers/{id}/contribute",
            "post",
            "Patterns & Context",
            "Submit contributor result to a scatter-gather barrier",
            "200",
        ),
        (
            "/admin/v1/context/compile",
            "post",
            "Patterns & Context",
            "Compile token-budgeted deterministic context pack",
            "200",
        ),
        (
            "/admin/v1/reflection/policies",
            "get",
            "Schema Registry & CDC",
            "List schema-guided self-correction / reflection policies",
            "200",
        ),
        (
            "/admin/v1/reflection/policies",
            "post",
            "Schema Registry & CDC",
            "Register schema reflection policy for a stream",
            "201",
        ),
        (
            "/admin/v1/reflection/policies/{ns}/{stream}",
            "delete",
            "Schema Registry & CDC",
            "Delete schema reflection policy",
            "200",
        ),
        (
            "/admin/v1/evals/compare",
            "post",
            "Evals & Budgets",
            "Run baseline-vs-candidate semantic drift evaluation & CI gate",
            "200",
        ),
        (
            "/admin/v1/evals/history",
            "get",
            "Evals & Budgets",
            "List historical evaluation reports from _sys.evals",
            "200",
        ),
        (
            "/admin/v1/budgets",
            "get",
            "Evals & Budgets",
            "List two-phase budget accounts",
            "200",
        ),
        (
            "/admin/v1/budgets",
            "post",
            "Evals & Budgets",
            "Create or update USD/token budget account",
            "201",
        ),
        (
            "/admin/v1/budgets/{id}/reserve",
            "post",
            "Evals & Budgets",
            "Atomically reserve estimated USD/tokens before fan-out (402 if exceeded)",
            "201",
        ),
        (
            "/admin/v1/budgets/{id}/settle",
            "post",
            "Evals & Budgets",
            "Settle active budget reservation with actual spend",
            "200",
        ),
        (
            "/admin/v1/budgets/{id}/release",
            "post",
            "Evals & Budgets",
            "Release unused budget reservation back to pool",
            "200",
        ),
        (
            "/v1/namespaces/{ns}/streams/{stream}/outbox/flush",
            "post",
            "Streams & Query",
            "Idempotent batch publish of transactional outbox rows",
            "200",
        ),
        (
            "/admin/v1/inbox/{consumer_group}/claim",
            "post",
            "Streams & Query",
            "Atomically claim (source, event_id) in consumer deduplication inbox",
            "200",
        ),
        (
            "/admin/v1/inbox/{consumer_group}/stats",
            "get",
            "Streams & Query",
            "Live consumer inbox deduplication stats",
            "200",
        ),
        (
            "/admin/v1/agents/{ns}/{agent_id}/circuit",
            "get",
            "Agents, Tasks & HITL",
            "Inspect per-agent health circuit breaker state",
            "200",
        ),
        (
            "/admin/v1/agents/{ns}/{agent_id}/health/failure",
            "post",
            "Agents, Tasks & HITL",
            "Record agent failure (auto-quarantines when threshold reached)",
            "200",
        ),
        (
            "/admin/v1/agents/{ns}/{agent_id}/health/success",
            "post",
            "Agents, Tasks & HITL",
            "Record agent success and close circuit breaker",
            "200",
        ),
        (
            "/admin/v1/agents/{ns}/{agent_id}/circuit/reset",
            "post",
            "Agents, Tasks & HITL",
            "Manually reset agent circuit breaker to closed",
            "200",
        ),
        (
            "/admin/v1/webhooks",
            "get",
            "Webhooks & Snapshots",
            "List outbound HTTP push webhook subscriptions",
            "200",
        ),
        (
            "/admin/v1/webhooks",
            "post",
            "Webhooks & Snapshots",
            "Create outbound HTTP push webhook subscription (HMAC-SHA256 signed)",
            "201",
        ),
        (
            "/admin/v1/webhooks/{id}",
            "delete",
            "Webhooks & Snapshots",
            "Delete outbound webhook subscription",
            "200",
        ),
        (
            "/admin/v1/streams/{ns}/{name}/snapshot",
            "get",
            "Webhooks & Snapshots",
            "Export stream events as portable NDJSON archive",
            "200",
        ),
        (
            "/admin/v1/streams/{ns}/{name}/restore",
            "post",
            "Webhooks & Snapshots",
            "Idempotently restore NDJSON snapshot archive into a stream",
            "200",
        ),
        (
            "/admin/v1/agents/canary",
            "get",
            "Agents, Tasks & HITL",
            "List weighted canary / A/B version traffic-splitting policies",
            "200",
        ),
        (
            "/admin/v1/agents/canary",
            "post",
            "Agents, Tasks & HITL",
            "Set weighted canary traffic-splitting policy by agent version",
            "201",
        ),
        (
            "/admin/v1/agents/canary/{ns}/{capability}",
            "delete",
            "Agents, Tasks & HITL",
            "Delete canary traffic-splitting policy",
            "200",
        ),
        (
            "/admin/v1/goals",
            "get",
            "Agentic Patterns",
            "List monitored Goals and SLA deadlines (_sys.goals)",
            "200",
        ),
        (
            "/admin/v1/goals",
            "post",
            "Agentic Patterns",
            "Register a monitored Goal with deadline/SLA watchdog",
            "201",
        ),
        (
            "/admin/v1/goals/{id}/progress",
            "post",
            "Agentic Patterns",
            "Report Goal progress or mark achieved",
            "200",
        ),
        (
            "/admin/v1/goals/sweep",
            "post",
            "Agentic Patterns",
            "Sweep Goals for SLA breaches and emit replan/HITL escalation events",
            "200",
        ),
        (
            "/v1/feedback",
            "get",
            "Agentic Patterns",
            "List recorded Learning & Adaptation feedback entries",
            "200",
        ),
        (
            "/v1/feedback",
            "post",
            "Agentic Patterns",
            "Submit agent feedback into _sys.feedback and ChaskiDB episodic memory",
            "201",
        ),
        (
            "/admin/v1/ai/reasoning-policy",
            "get",
            "Agentic Patterns",
            "Get active AI Gateway reasoning enforcement policy (CoT/ToT/provider_effort)",
            "200",
        ),
        (
            "/admin/v1/ai/reasoning-policy",
            "put",
            "Agentic Patterns",
            "Configure AI Gateway reasoning enforcement policy",
            "200",
        ),
        (
            "/admin/v1/ai/reasoning-policy/apply",
            "post",
            "Agentic Patterns",
            "Apply reasoning policy to a prompt payload and validate minimum reasoning steps",
            "200",
        ),
        (
            "/admin/v1/auth/provenance/keys",
            "get",
            "Security & Auth",
            "List registered Ed25519 agent public keys",
            "200",
        ),
        (
            "/admin/v1/auth/provenance/keys",
            "post",
            "Security & Auth",
            "Register an Ed25519 public key for an agent or principal",
            "201",
        ),
        (
            "/admin/v1/auth/provenance/keys/{agent_id}",
            "delete",
            "Security & Auth",
            "Revoke an agent's Ed25519 public key",
            "204",
        ),
        (
            "/admin/v1/auth/provenance/policy",
            "get",
            "Security & Auth",
            "Get Ed25519 event provenance enforcement policy",
            "200",
        ),
        (
            "/admin/v1/auth/provenance/policy",
            "put",
            "Security & Auth",
            "Toggle mandatory Ed25519 signature enforcement on ingest",
            "200",
        ),
        (
            "/admin/v1/auth/provenance/verify-delegation",
            "post",
            "Security & Auth",
            "Verify an Ed25519 signed delegation chain and attenuated scopes",
            "200",
        ),
        (
            "/v1/privacy/subjects",
            "get",
            "Privacy & Compliance",
            "List per-subject AES-256-GCM DEK statuses (active or crypto-shredded)",
            "200",
        ),
        (
            "/v1/privacy/subjects/{id}/keys",
            "delete",
            "Privacy & Compliance",
            "Crypto-shred a subject's DEK for LGPD/GDPR Right to Erasure on immutable logs",
            "200",
        ),
        (
            "/v1/privacy/encrypt",
            "post",
            "Privacy & Compliance",
            "Envelope-encrypt specified PII fields using per-subject AES-256-GCM DEK",
            "200",
        ),
        (
            "/v1/privacy/decrypt",
            "post",
            "Privacy & Compliance",
            "Decrypt PII fields (returns [CRYPTO-SHREDDED] for erased subjects)",
            "200",
        ),
        (
            "/admin/v1/auth/sandbox/policies",
            "get",
            "Security & Auth",
            "List Policy-as-Code least-privilege tool sandbox policies",
            "200",
        ),
        (
            "/admin/v1/auth/sandbox/policies",
            "post",
            "Security & Auth",
            "Create or update a least-privilege tool sandbox & Auto-HITL policy",
            "201",
        ),
        (
            "/admin/v1/auth/sandbox/policies/{id}",
            "delete",
            "Security & Auth",
            "Delete a tool sandbox policy",
            "204",
        ),
        (
            "/admin/v1/auth/sandbox/evaluate",
            "post",
            "Security & Auth",
            "Dry-run evaluate a tool call against sandbox policies",
            "200",
        ),
        (
            "/v1/db/checkpoint",
            "post",
            "ChaskiDB",
            "Persist in-memory HNSW v2 vector indices to redb for instant cold-boot recovery",
            "200",
        ),
        (
            "/admin/v1/cluster/forward/streams/{ns}/{stream}/events",
            "post",
            "Cluster & Raft",
            "Publish an event with automatic follower-to-leader HTTP forwarding",
            "202",
        ),
    ];
    for &(p, m, tag, summary, status) in ops.iter().chain(crate::openapi_ops::OPERATIONS) {
        add_op(&mut paths, p, m, tag, summary, status);
    }

    paths.insert("/admin/v1/streams/{ns}/{name}/ack-receipt".into(), json!({"get":{
        "summary":"First durable consumer ACK for a group and stream position (CHASKI_AUDIT_ACKS)",
        "parameters":[
            {"name":"ns","in":"path","required":true,"schema":{"type":"string"}},
            {"name":"name","in":"path","required":true,"schema":{"type":"string"}},
            {"name":"stream_id","in":"query","required":true,"schema":{"type":"string"}},
            {"name":"group","in":"query","required":true,"schema":{"type":"string"}},
            {"name":"partition","in":"query","required":true,"schema":{"type":"integer","minimum":0}},
            {"name":"sequence","in":"query","required":true,"schema":{"type":"integer","minimum":1}}
        ],
        "responses":{"200":{"description":"receipt is null if no ACK was recorded"},"400":{"description":"Invalid position, mismatched stream ID or audit disabled"},"404":{"description":"Stream missing"}}
    }}));
    paths.insert("/readyz".into(), json!({"get": {
        "tags": ["Observability & OTLP"],
        "summary": "Metadata storage readiness",
        "responses": {"200":{"description":"Available"}, "503":{"description":"Storage unavailable or probe timed out"}}
    }}));
    paths.insert("/writez".into(), json!({"get": {
        "tags": ["Observability & OTLP"],
        "summary": "Whether this member accepts publications",
        "description": "In a quorum cluster only the leader answers 200, and only while it reaches a majority.",
        "responses": {"200":{"description":"Accepts publications"}, "503":{"description":"Follower, no majority, or storage unavailable"}}
    }}));
    if let Some(route) = paths.get_mut("/v1/namespaces/{ns}/streams/{stream}/events") {
        describe_event_pages(&mut route["get"]);
        route["post"]["responses"]["429"] = json!({"description": "Publish capacity reached before append. Wait for retry_after_ms, then retry with backoff and the same event ID."});
    }
    if let Some(route) = paths.get_mut("/admin/v1/agents/subscriptions/deliver") {
        let op = &mut route["post"];
        op["requestBody"] = json!({"required":true,"content":{"application/json":{"schema":{"type":"object","required":["request","event_id","event_type","payload","routes","tokens"],"properties":{"request":{"type":"object"},"event_id":{"type":"string"},"event_type":{"type":"string"},"payload":{},"routes":{"type":"object","additionalProperties":{"type":"string"}},"tokens":{"type":"object","writeOnly":true,"additionalProperties":{"type":"string"}}}}}}});
        op["responses"]["409"] =
            json!({"description":"Conflicting decision or changed destination"});
    }
    if let Some(route) = paths.get_mut("/admin/v1/agents/subscriptions/preview") {
        let op = &mut route["post"];
        op["description"] = json!(
            "Optionally provide embeddings with model, revision, normalized query and one normalized interests vector per agent. Pin external-cosine-v1:{model}:{revision}:{dimension} using Chaski-Matcher."
        );
        op["parameters"] = json!([{"name":"Chaski-Matcher","in":"header","required":false,
            "schema":{"type":"string"}, "example":crate::subscription_preview::MATCHER}]);
        op["responses"]["400"] =
            json!({"description":"Invalid preview or duplicate matcher header"});
        op["responses"]["409"] = json!({"description":"Incompatible matcher"});
        for status in ["200", "409"] {
            op["responses"][status]["headers"] =
                json!({"Chaski-Matcher":{"schema":{"type":"string"}}});
        }
    }

    describe_authentication(&mut paths);
    Json(json!({
        "openapi": "3.1.0",
        "info": {
            "title": "Chaski — AI Agent Event Broker API",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "Single-binary Event-Driven Agentic Architecture runtime: durable segmented log, Schema Registry (JSON/Avro/Protobuf + CDC), Agents/Tasks/HITL, Vector Memory, Event Pipes, Event-Sourced Sagas, AI Gateway, MCP 2026-07-28, A2A v1.0, Zero-Trust Auth, OTLP Export, and Raft Clustering.",
            "license": {
                "name": "Apache-2.0",
                "url": "https://www.apache.org/licenses/LICENSE-2.0"
            }
        },
        "security": [{ "bearer": [] }],
        "components": { "securitySchemes": { "bearer": {
            "type": "http",
            "scheme": "bearer",
            "description": "API key (chk_ak_...), JWT, stream grant or administrator token. Required on every operation once enforcement is on. An open broker accepts requests without it."
        }}},
        "paths": Value::Object(paths)
    }))
}

fn describe_event_pages(op: &mut Value) {
    op["description"] = json!(
        "Returns one page. The events of a partition are in the order of the log, and partitions are mixed by time. To read on, send next_cursor back unchanged as cursor while has_more is true. A page can be empty and still have more after it, when its events have expired. When has_more is false, the same cursor returns the events published later. Do not compute from_sequence from a page: sequences count within each partition, so events would be missed or repeated."
    );
    if let Some(parameters) = op["parameters"].as_array_mut() {
        parameters.extend([
            json!({"name":"cursor","in":"query","required":false,"schema":{"type":"string"},"example":"0:12,1:5",
                "description":"next_cursor of the last page. Cannot be sent with from_sequence."}),
            json!({"name":"from_sequence","in":"query","required":false,"schema":{"type":"integer","minimum":1,"default":1},
                "description":"First sequence to read in every partition"}),
            json!({"name":"limit","in":"query","required":false,"schema":{"type":"integer","minimum":1,"maximum":500,"default":100}}),
            json!({"name":"decrypt_pii","in":"query","required":false,"schema":{"type":"boolean","default":false},
                "description":"Needs a credential that may decrypt"}),
        ]);
    }
    op["responses"]["200"]["content"] = json!({"application/json":{"schema":{
        "type":"object",
        "required":["events","next_cursor","has_more"],
        "properties":{
            "events":{"type":"array","items":{"type":"object"}},
            "next_cursor":{"type":"string"},
            "has_more":{"type":"boolean"}
        }
    }}});
    op["responses"]["400"] =
        json!({"description":"The cursor does not fit the stream, or came with from_sequence"});
    op["responses"]["404"] = json!({"description":"Stream missing"});
}

/// Marks the operations that take no bearer credential and documents the refusals of the others.
fn describe_authentication(paths: &mut serde_json::Map<String, Value>) {
    for (path, methods) in paths {
        let Some(methods) = methods.as_object_mut() else {
            continue;
        };
        let open = crate::boundary::is_public(path) || crate::boundary::has_own_secret(path);
        for operation in methods.values_mut().filter(|op| op.is_object()) {
            if open {
                operation["security"] = json!([]);
                continue;
            }
            for (status, description) in [
                ("401", "Missing or invalid credential"),
                ("403", "The credential does not allow this operation"),
            ] {
                if operation["responses"][status].is_null() {
                    operation["responses"][status] = json!({ "description": description });
                }
            }
        }
    }
}

const DOCS_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Chaski API Docs (OpenAPI 3.1)</title>
<style>
  body { font-family: system-ui, -apple-system, sans-serif; background: #0b1020; color: #e2e8f0; margin: 0; padding: 24px; }
  .wrap { max-width: 1080px; margin: 0 auto; }
  h1 { margin: 0 0 6px; font-size: 24px; }
  .muted { color: #94a3b8; font-size: 13px; }
  .bar { display: flex; gap: 10px; margin: 16px 0; }
  input { flex: 1; background: #141b34; color: #e2e8f0; border: 1px solid #263159; border-radius: 6px; padding: 8px 12px; }
  a.btn, button { background: #2563eb; color: #fff; border: 0; border-radius: 6px; padding: 8px 12px; cursor: pointer; text-decoration: none; font-size: 13px; }
  .ep { background: #11182d; border: 1px solid #222d52; border-radius: 8px; padding: 12px 14px; margin-bottom: 10px; }
  .ep-head { display: flex; align-items: center; gap: 10px; cursor: pointer; }
  .m { font-family: monospace; font-weight: 700; font-size: 12px; padding: 2px 8px; border-radius: 4px; text-transform: uppercase; }
  .GET { background: #065f46; color: #a7f3d0; }
  .POST { background: #1e40af; color: #bfdbfe; }
  .DELETE { background: #991b1b; color: #fecaca; }
  .path { font-family: monospace; font-size: 14px; }
  .tag { margin-left: auto; font-size: 11px; color: #93c5fd; background: #172554; padding: 2px 8px; border-radius: 999px; }
  .try { margin-top: 10px; display: none; border-top: 1px solid #1e2948; padding-top: 10px; }
  .try.open { display: block; }
  textarea { width: 100%; min-height: 70px; background: #090e1c; color: #e2e8f0; border: 1px solid #263159; border-radius: 6px; font-family: monospace; padding: 8px; box-sizing: border-box; }
  pre { background: #090e1c; padding: 10px; border-radius: 6px; overflow: auto; max-height: 260px; font-size: 12px; }
</style>
</head>
<body>
<div class="wrap">
  <h1 id="title">Chaski API Docs</h1>
  <div class="muted" id="desc">Loading /openapi.json...</div>
  <div class="bar">
    <input id="filter" placeholder="Filter endpoints by path, tag, or summary..."/>
    <a class="btn" href="/openapi.json" target="_blank">OpenAPI 3.1 JSON</a>
    <a class="btn" href="/asyncapi.json" target="_blank">AsyncAPI 3.0 JSON</a>
    <a class="btn" href="/llmapi.json" target="_blank">LLMAPI 1.0 JSON</a>
    <a class="btn" href="/llms.txt" target="_blank">llms.txt</a>
    <a class="btn" href="/ui" style="background:#334155">Web Console</a>
  </div>
  <div id="list"></div>
</div>
<script>
let all = [];
fetch('/openapi.json').then(r => r.json()).then(spec => {
  document.getElementById('title').textContent = spec.info.title + ' (v' + spec.info.version + ')';
  document.getElementById('desc').textContent = spec.info.description;
  for (const [path, methods] of Object.entries(spec.paths)) {
    for (const [method, op] of Object.entries(methods)) {
      all.push({ path, method: method.toUpperCase(), summary: op.summary || '', tag: (op.tags && op.tags[0]) || 'General' });
    }
  }
  render('');
});
document.getElementById('filter').addEventListener('input', e => render(e.target.value.toLowerCase()));
function render(q) {
  const root = document.getElementById('list');
  root.innerHTML = '';
  all.filter(x => !q || x.path.toLowerCase().includes(q) || x.summary.toLowerCase().includes(q) || x.tag.toLowerCase().includes(q))
     .forEach((ep, i) => {
       const el = document.createElement('div');
       el.className = 'ep';
       el.innerHTML = `<div class="ep-head"><span class="m ${ep.method}">${ep.method}</span><span class="path">${ep.path}</span><span class="muted">${ep.summary}</span><span class="tag">${ep.tag}</span></div>
         <div class="try" id="try-${i}">
           <div class="bar"><input id="url-${i}" value="${ep.path}"/><button onclick="send(${i},'${ep.method}')">Send</button></div>
           ${ep.method === 'POST' ? `<textarea id="body-${i}">{}</textarea>` : ''}
           <pre id="out-${i}">Click Send to execute live request...</pre>
         </div>`;
       el.querySelector('.ep-head').onclick = () => document.getElementById('try-' + i).classList.toggle('open');
       root.appendChild(el);
     });
}
async function send(i, method) {
  const url = document.getElementById('url-' + i).value;
  const opts = { method, headers: {} };
  const bodyEl = document.getElementById('body-' + i);
  if (bodyEl) { opts.headers['Content-Type'] = 'application/json'; opts.body = bodyEl.value; }
  const out = document.getElementById('out-' + i);
  try {
    const res = await fetch(url, opts);
    const txt = await res.text();
    out.textContent = `HTTP ${res.status}\n` + txt;
  } catch (e) { out.textContent = String(e); }
}
</script>
</body>
</html>"#;

async fn interactive_docs() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        DOCS_HTML,
    )
}
