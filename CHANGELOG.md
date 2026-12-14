# Changelog

All notable changes to **Chaski** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.5.0] - 2026-12-13

### Added
- **Native MCP Tools for Vector Memory & Stream Query (`chaski-gateway-mcp`, `chaski-server`)**
  - Added `chaski_memory_upsert`, `chaski_memory_search`, and `chaski_query_stream` as built-in MCP `2026-07-28` server tools sharing the live `VectorMemoryStore` with REST APIs.
- **Declarative Event Pipes & Stream Routing Rules (`chaski-core`, `chaski-server`)**
  - `EventPipeEngine` routing matching events from `source_stream` to `target_stream` by `event_type` (exact or wildcard prefix like `billing.*`) and JSON payload predicates (`FieldFilter`).
  - Preserves `causation_id`, `correlation_id`, `traceparent`, stamps deterministic derived IDs, supports `override_event_type` + `add_headers`, and enforces self-loop rejection + `max_hops` anti-loop protection.
  - REST API (`GET/POST /admin/v1/pipes`, `DELETE /admin/v1/pipes/{id}`) hooked live into HTTP event publishing.

## [0.4.0] - 2026-12-12

### Added
- **Agent Long-Term Vector Memory Store (`chaski-agents`, `chaski-server`)**
  - `VectorMemoryStore` scoped by `(namespace, agent_id, session_id)` with hybrid cosine-similarity top-K recall, tag filtering, metadata, TTL expiration & pruning, and `_sys.memory` audit trail.
  - REST API: `POST /admin/v1/memory`, `POST /admin/v1/memory/search`, `GET/DELETE /admin/v1/memory/{id}`.
- **Stream Query, Filter & Group-By Aggregation Engine (`chaski-core`, `chaski-server`, `chaski-cli`)**
  - `query_stream` supporting envelope filters, dotted JSON payload predicates (`eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `contains`, `exists`), time ranges, and `group_by` bucket counts.
  - REST endpoint `POST /v1/namespaces/{ns}/streams/{stream}/query` and `chaski query` CLI command.
- **Multi-Node HTTP Raft Transport (`chaski-server`)**
  - Real `HttpRaftTransport` calling `/internal/raft/{vote,append}` + `ClusterConfig` and `spawn_server_with_cluster`.
  - Live 3-node TCP/HTTP `chaski-server` E2E cluster test validating election, replication across all 3 nodes, and live leader failover.
- **Web Console v3 (`web/`)**
  - Added **Memory & Query** tab with interactive **Vector Memory Explorer** and **Stream Query Playground**, rebuilt into `web/dist/index.html` (`300.48 kB`, `87.90 kB` gzip).

## [0.3.0] - 2026-12-11

### Added
- **Recurring Event Scheduler & Cron Workflow Timers (`chaski-core`, `chaski-server`, `chaski-cli`)**
  - `EventScheduler` with lightweight cron/interval expression parser (`@every <N><ms|s|m|h>`, `@minutely`/`@hourly`/`@daily`, `*/N * * * *`), deterministic run IDs, missed-fire coalescing, `max_runs` auto-pause, and `_sys.timers` audit stream.
  - REST API (`/admin/v1/schedules/*`) and CLI (`chaski schedule {list,create,pause,resume,trigger,delete}`).
- **Vector Semantic Routing & In-Memory Semantic Cache (`chaski-agents`, `chaski-gateway-ai`)**
  - Air-gap-ready `CosineSemanticRouter` (L2-normalized word unigram + character trigram feature hashing + pluggable `EmbedderFn`) wired into `AgentRegistry` and exposed via `POST /admin/v1/agents/route/semantic`.
  - `InMemorySemanticCache` with cosine similarity threshold, TTL, capacity cap, and hit/miss stats wired into `AiGateway`.
- **OpenTelemetry OTLP/HTTP Trace Exporter & NDJSON Audit Export (`chaski-core`, `chaski-server`)**
  - `causation_graph_to_otlp_json` (`opentelemetry.proto.trace.v1.TracesData`) + W3C `traceparent` propagation on HTTP publish.
  - Endpoints `GET /admin/v1/traces/otlp`, `POST /admin/v1/traces/otlp/push`, and `GET /admin/v1/audit/export` (`application/x-ndjson`).
- **Web Console v2 (`web/`)**
  - Added **Schedules & Timers** and **Cluster, Burst & CDC** control plane tabs (Raft node status/election, AI Token-Storm Burst telemetry, Semantic Intent Router Lab, CDC viewer, and OTLP/NDJSON export links) rebuilt into the single-binary `web/dist/index.html` bundle.

## [0.2.0] - 2026-12-11

### Added
- **Core Log & Broker (`chaski-log`, `chaski-core`)**
  - Append-only segmented log with CRC32 framing, configurable fsync policies, compaction, retention, and crash-recovery guarantees.
  - Durable consumer groups, visibility timeouts, ack/nack with backoff, per-group DLQ routing (`x-chaski-dlq-group`), delayed/scheduled delivery, TTL, and request-reply.
  - Idempotency Payload-Hash Guard (`IdempotencyConflict` / HTTP `409` / gRPC `ALREADY_EXISTS`).
  - Durable Execution Journal (`ExecutionJournal` on `_sys.journal.<task_id>`) and `KeySharedDispatcher`.
- **Schema Registry & Governance (`chaski-schema`)**
  - Confluent-compatible REST API supporting JSON Schema, Apache Avro, and Protobuf behind a unified `SchemaFormat` trait.
  - Compatibility modes (`NONE`, `BACKWARD`, `FORWARD`, `FULL` + `_TRANSITIVE`), PII field markers, soft delete, diff/lint CLI.
  - Consumer-Driven Contracts (`CdcRegistry`), Tool Schema Registry, and `UpcasterPipeline`.
- **Agent Layer (`chaski-agents`)**
  - Agent Registry with capability-based load balancing and concurrency limits.
  - Task Lifecycle FSM (`submitted -> working -> input-required -> completed/failed/canceled`) with cascading cancellation, steering, and HITL approvals with cryptographic `args_sha256` TOCTOU binding, timeout watcher, and first-decision-wins late-decision guard.
  - Publish/Delivery Interceptor Chain (loop/causation cycle detection, deadlines, budgets, rate limits, PII redaction).
  - Shared versioned KV store (CAS) and Object Store.
- **Built-in AI Gateway (`chaski-gateway-ai`)**
  - OpenAI-compatible HTTP + SSE streaming endpoint with pluggable providers (OpenAI-compatible, Anthropic, Ollama, vLLM, deterministic `MockEchoProvider`).
  - Virtual keys, fallback chains, circuit breakers, exact-match cache, pre/post guardrails (`PromptInjectionGuardrail`, `PiiRedactionGuardrail`, `JsonOutputGuardrail`), and `_sys.audit.llm` audit stream.
  - Atomic `Reserve -> Settle / Release` Budget Reservation Saga (`reserve_budget`, `settle_budget`, `release_budget`).
  - Token-Storm Burst Circuit Breaker with priority lanes (`Critical`, `Interactive`, `Batch`) and load shedding.
- **Native Gateways (`chaski-gateway-mcp`, `chaski-gateway-a2a`)**
  - MCP `2026-07-28` Server & Proxy (with `2025-11-25` shim), SSRF CIDR guard, `events/poll`, HMAC-SHA256 serverless webhook triggers, and cross-gateway prompt-injection/PII guardrails.
  - A2A `v1.0` Server & Client Federation with signed `/.well-known/agent-card.json`, JSON-RPC 2.0, HTTP+JSON REST, SSE streaming, and SSRF-protected push webhooks.
- **Zero-Trust Security (`chaski-auth`)**
  - Salted SHA-256 API keys (`chk_ak_*`), HS256 JWT, mTLS/SPIFFE, `stamp_verified_sender`, per-event-type publish ACLs (blocking `agent:*` from `approval.decided` and `_sys.*`), live Policy-as-Events (`_sys.policies`), and tamper-evident hash-chained `_sys.audit.security` (`chaski audit verify`).
- **Observability, Replay & Chaos (`chaski-core`, `chaski-server`)**
  - Prometheus `/metrics`, Causation Graph API, Orphan Detector, Replay Regression Diff (`chaski replay diff`), and Per-Group DLQ Triage/Redrive (`chaski dlq redrive`).
  - Native signed webhook ingest (`/v1/ingest/webhooks/{source}`).
  - Automated 15-Scenario Failure-Injection Chaos Suite with ON/OFF control runs.
- **Raft Consensus Clustering (`chaski-log`, `chaski-server`)**
  - Pure-Rust Raft engine (`RaftNode`, `RaftLogStore`, `RaftSequencer`) with leader election, replication, anti-split-brain, failover, and healed follower catch-up.
- **Web Console, SDKs & Deployment**
  - Single-binary embedded Web Console with Live Stream Visualizer, Topology Map, Causation & DLQ explorer.
  - Zero-dependency Python (`chaski-sdk`) and TypeScript (`@chaski/sdk`) SDKs, 5 EDAA reference patterns, Dockerfile, `docker-compose.yml`, Helm chart, and systemd unit.

## [0.1.0] - 2026-12-07

### Added
- Initial architecture design (`docs/design/00-architecture.md`, `01-roadmap.md`), workspace skeleton, and core event log foundation.
