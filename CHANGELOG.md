# Changelog

All notable changes to **Chaski** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- **Raft quorum engine (`chaski-log`, `chaski-core`, `chaski-server`)**
  - Parallel fan-out with commit at quorum, group commit of proposals, apply-time deduplication (`DedupKey`), a leader no-op that commits inherited entries, and `RaftNode::resign()`.
  - `Broker::open_quorum` replicates stream definitions (with their original `stream_id`) and idempotency receipts through an `ApplyHook`. `Broker::create_stream_replicated` returns after a majority holds the stream.
  - The quorum server now elects a leader and heartbeats on its own. Set `CHASKI_CLUSTER_AUTO_ELECT=false` (or `ClusterConfig::auto_elect = false`) to elect by hand through `/admin/v1/cluster/elect`.

- **Replicated consumer-group state.** Cursors, in-flight leases, ACKs (with audit receipts), NACK/retry/dead-letter transitions and manual seek/reset are Raft entries applied identically on every member. After a change of leader the new leader redelivers unacknowledged records once, and never an acknowledged one. Only the leader dispatches and acknowledges; a follower answers 503.
- **A new leader serves only after it applied what was acknowledged before its term** (`RaftNode::is_serving`). Requests wait up to 2 s for it, then answer a retryable 503.

- **Control-plane replication hook.** `Broker::open_quorum_with` registers a `ControlHandler` per kind prefix before recovery, and `Broker::replicate_control` returns after a majority committed the change and this node applied it. Permissions and schemas plug into it instead of writing locally.

- **Replicated schema registry.** In quorum mode every registry write (register, delete version/subject, compatibility config, metadata) is a Raft entry applied in order on every member, so a new leader holds the same schemas, IDs and compatibility history. A refused schema is answered as a client error; only a storage failure faults a node. A follower or a leader without a majority answers HTTP 503 (`error_code` 50003).

### Changed
- `Broker::reset_cursor` is now `async`.
- A follower, or a leader without a majority, answers HTTP 503 / gRPC `Unavailable` instead of 500.
- Deleting a stream is refused on a clustered broker; delayed messages are unsupported in quorum mode.

### Not yet replicated
- Permissions and audit-writer state; snapshots are not transferable between nodes.

## [0.9.0] - 2026-12-22 (Pre-GA Consolidation)

> **Version Policy:** All capabilities previously tracked across `0.9.0`–`1.3.0` plus the AI-Native Governance, Agentic Commerce, and Security Hardening work are consolidated into **`0.9.0` (Pre-GA)** with **zero features removed**. `1.0.0` GA is reserved until full enterprise production acceptance criteria (predictable NVMe tail latency, multi-node Raft failover with remote snapshots across independent hosts, and final unified security-boundary sign-off) are completed.

### Added (AI-Native Governance, Agentic Commerce & Research)
- **Agentic Commerce Broker (`chaski-auth`, `chaski-server`, `sdks/`, `examples/`)** (`#224`)
  - Cryptographic Ed25519 `CommerceMandate`, co-signed `CommerceAgreement`, and `EvidenceBundle` verification endpoints (`/v1/commerce/{mandates/verify,agreements/verify,evidence/build,evidence/verify}`), runnable B2B negotiation demo, and pluggable external MCP payment rail adapter (`x402-usdc`, `google-ap2`, `openai-acp`, `pix-br`) verified live through `McpProxy` + `ToolSandbox` Auto-HITL.
- **Five P2 AI-Native Governance Engines (`chaski-gateway-ai`, `chaski-schema`, `chaski-agents`, `chaski-server`, `sdks/`)** (`#225`, `#226`)
  - **Event-Driven Semantic Cache Invalidation & Decision Replay** (`/v1/ai/cache/*`) with explicit field-filtered dependencies, implicit spatial invalidation (`GeoBoundingBox` + dynamic top-K Haversine `GeoRadiusScope` `R_k`), and `DecisionEvidenceRecord` logs.
  - **Semantic Contract Drift Detection** (`/v1/schemas/drift/*`) catching business-meaning, enum, unit, policy, and runtime data drift on structurally identical schemas.
  - **Semantic Idempotency & Multi-Source Event Deduplication** (`/v1/events/idempotency/*`) distinguishing exact duplicates, same-source semantic duplicates, and independent multi-source corroborations.
  - **Minimum Sufficient Context Selector** (`/v1/context/select`) using cost-aware submodular MMR with early stopping at `1 - epsilon`.
  - **Event Storm Prevention** (`/v1/events/storm/*`) halting indirect multi-agent cycles, hop-depth loops, and fan-out storms (`409 Conflict` + `cycle_path`).
  - Full Python & TypeScript SDK parity + reproducible Montreal YUL POI benchmark (`examples/research-semantic-cache-invalidation/`, achieving `97.30%` token reduction, `0.00%` stale rate, `0` false invalidations, and `J = 14.19`).

### Added (Security Hardening, Storage & Cluster Prep)
- **Security Hardening & Supply-Chain Controls** (`#218`, `#219`, `#220`, `#221`, `#222`)
  - Persisted security policies, API keys, RBAC rules, webhooks, schedules, and AI virtual keys; HTTP/gRPC/MCP security parity; mandatory authenticated `ToolSandbox`; DNS-pinned SSRF egress firewall on webhooks, OTLP, MCP, and A2A; audit chain restart hydration & >500 pagination; strict `CHASKI_MASTER_KEK_B64` validation; SHA-pinned GitHub Actions + SPDX SBOM + SLSA build provenance; authenticated Raft HTTP transport; persistent `.idx`/`.tix` handles and group-commit writer lanes.

### Added (Consolidated from prior 0.9.x–1.3.x milestones)
- **Event-Driven DAG Workflow Orchestrator (`chaski-agents`, `chaski-server`)** (`#142`)
  - Deterministic Kahn topological sorting with cycle/self-loop detection, automatic parallel fan-out (`ready_nodes`), dependency-driven fan-in (`newly_ready`), failure propagation (`skipped`), and event-sourced audit trail (`_sys.dags`).
- **Versioned Agent Prompt Registry (`chaski-agents`, `chaski-server`)** (`#143`)
  - Immutable prompt versions with automatic `{{variable}}` extraction, SHA-256 content pinning, mutable aliases (`production`, `canary`, `staging`), strict/lenient rendering, and exposure in `/llmapi.json`.
- **Native AsyncAPI 3.0 & LLMAPI / `llms.txt` Discovery (`chaski-server`)** (`#152`, `#153`)
  - `GET /asyncapi.json`, `POST /v1/asyncapi/import`, `GET /llmapi.json`, `GET /llms.txt`, and `GET /llms-full.txt`.
- **SSRF & Egress Firewall + Data-Plane Guardrails (`chaski-auth`, `chaski-server`)** (`#147`, `#148`)
  - Blocks private/loopback/link-local/cloud-metadata/CGNAT targets; inspects payloads for secrets and prompt-injection signatures.
- **Native Outbound Webhooks, Portable NDJSON Snapshots, Weighted Canary Splits & Web Console v7/v8** (`#128`, `#129`, `#130`, `#135`, `#136`, `#137`)
- **Broker-Managed Outbox Batch Flush, Consumer Inbox Dedup, Agent Health Circuit Breakers & Deployment Pack** (`#116`, `#117`, `#118`, `#119`, `#124`)
- **Visual `README.md` Redesign & `Developed by Daath.ai` Attribution** (`#227`, `#228`).

## [0.8.0] - 2026-12-14

### Added
- **Web Console v6 (`web/`)** (`#105`)
  - Added **Evals & Budgets** tab (`web/src/EvalAndBudgetsV6.tsx`) with interactive Baseline-vs-Candidate Eval Drift Gate runner, field-level diff table, `_sys.evals` history viewer, and Two-Phase Budget Guard live Reserve/Settle/Release dashboard (`web/dist/index.html` 327.79 kB, 92.76 kB gzip).
- **Native MCP Tools for Eval Drift Gate & Two-Phase Budget Guard (`chaski-gateway-mcp`, `chaski-server`)** (`#106`)
  - Added `chaski_eval_compare`, `chaski_budget_reserve`, `chaski_budget_settle`, and `chaski_budget_release` as built-in MCP `2026-07-28` server tools sharing the live `BudgetGuard` with REST APIs.
- **Python & TypeScript SDK Parity (`sdks/python`, `sdks/typescript`)** (`#107`)
  - Added typed wrappers for `eval_compare`, `eval_history`, `upsert_budget`, `list_budgets`, `get_budget`, `reserve_budget`, `settle_budget`, and `release_budget`.
- **Embedded OpenAPI 3.1 Spec Sync (`chaski-server`)** (`#108`)
  - Updated `GET /openapi.json` and `GET /docs` with all v0.6–v0.8 endpoints (`/admin/v1/windows`, `/admin/v1/gathers`, `/admin/v1/context/compile`, `/admin/v1/reflection/policies`, `/admin/v1/evals/*`, `/admin/v1/budgets/*`).
- **EDAA Support-Triage Reference Example (`examples/edaa-support-triage/`)** (`#109`)
  - Added runnable zero-dependency Python workflow (`run_triage_demo.py` + `README.md`) and integrated Rust E2E test (`edaa_support_triage_e2e.rs`) combining Schema Reflection, Two-Phase Budget Guard, Event-Sourced Saga with reverse compensation, and Eval Drift Gate.

## [0.7.0] - 2026-12-14

### Added
- **Web Console v5 (`web/`)** (`#94`)
  - Added **Patterns & Context** tab (`web/src/AgentPatternsV5.tsx`) for managing Event Coalescing Windows, Scatter-Gather Barriers, Schema Reflection Policies, and testing the Token-Budgeted Context Compiler interactively, plus direct OpenAPI Explorer (`/docs`) sidebar shortcut (`web/dist/index.html` 318.57 kB, 90.98 kB gzip).
- **Python & TypeScript SDK Parity (`sdks/python`, `sdks/typescript`)** (`#95`)
  - Added typed wrappers for Coalescing Windows, Scatter-Gather Barriers, Context Engineering Compiler, and Schema Reflection Policies.
- **Agentic Evaluation & Regression Replay Harness (`chaski-core`, `chaski-server`)** (`#96`)
  - `run_eval_compare` and `list_eval_history` comparing `baseline_stream` vs `candidate_stream` grouped by case key with field-level semantic drift detection, `pass_rate` CI gating (`min_pass_rate`), and `_sys.evals` audit trail (`POST /admin/v1/evals/compare`, `GET /admin/v1/evals/history`).
- **Event-Driven Two-Phase Budget Reservation & Settlement Guard (`chaski-agents`, `chaski-server`)** (`#97`)
  - `BudgetGuard` supporting atomic `reserve` (`402 Payment Required` on breach), `settle`, `release`, and TTL expiry so parallel fan-out agents cannot overrun USD/token caps, with full audit events on `_sys.budgets` (`/admin/v1/budgets/*`).
- **CLI Support for Agentic Patterns & CI Eval Gate (`chaski-cli`)** (`#98`)
  - Added `chaski window {list,create,delete}`, `chaski gather {list,create,get}`, `chaski reflection {list,create,delete}`, and `chaski eval {compare,history}` (exiting non-zero when `gate_passed != true`).

## [0.6.0] - 2026-12-13

### Added
- **Event-Sourced Saga Orchestrator (`chaski-agents`, `chaski-server`)** (`#72`)
  - `SagaOrchestrator` persisted on `_sys.sagas` with LIFO reverse compensation, `Escalated` state for compensation failures, and full `rebuild_from_log` crash recovery.
  - REST API: `GET/POST /admin/v1/sagas`, `GET /admin/v1/sagas/{id}`, and step transition endpoints.
- **Event Coalescing, Debouncing & Windowed Micro-Batching Engine (`chaski-core`, `chaski-server`)** (`#82`)
  - `CoalescingWindowEngine` implementing the Funnel → Partition → Filter → Coalesced Batch pipeline (`max_events`, `max_wait_ms`, `debounce_ms`) with live 50 ms flush ticker and Admin REST API (`/admin/v1/windows`).
- **Scatter-Gather / Fan-In Barrier Coordinator (`chaski-agents`, `chaski-server`)** (`#83`)
  - `GatherCoordinator` supporting `All`, `Quorum(N)`, and `BestEffort` fan-in policies, automatic timeout sweeping, and `chaski.gather.completed` event emission (`/admin/v1/gathers`).
- **Context Engineering Compiler & Token-Budgeted Context Packs (`chaski-server`)** (`#84`)
  - `POST /admin/v1/context/compile` assembling deterministic, token-budgeted context packs from recent stream events, semantic vector memory recall, active tasks, and sagas.
- **Schema-Guided Self-Correction / Reflection Loop (`chaski-core`, `chaski-server`)** (`#85`)
  - `ReflectionGuard` intercepting schema validation failures on publish, emitting structured `chaski.schema.repair_requested` events with validation error + expected schema + rejected payload + `x-chaski-repair-attempt`, and parking into DLQ (`chaski.schema.repair_exhausted`) once `max_repair_attempts` is exhausted (`/admin/v1/reflection/policies`).
- **Native MCP Tools for Sagas, Schedules & Event Pipes (`chaski-gateway-mcp`, `chaski-server`)** (`#80`)
  - Added 6 built-in MCP tools (`chaski_saga_start`, `chaski_saga_get`, `chaski_schedule_create`, `chaski_schedule_list`, `chaski_pipe_create`, `chaski_pipe_list`).
- **Embedded OpenAPI 3.1 Spec & Air-Gap Interactive API Explorer (`chaski-server`)** (`#79`)
  - `GET /openapi.json` and zero-CDN interactive `GET /docs` explorer embedded directly in the single binary.
- **Python & TypeScript SDK Parity (`sdks/python`, `sdks/typescript`)** (`#73`)
  - Added typed wrappers for Vector Memory, Stream Query, Semantic Routing, Schedules, Event Pipes, Sagas, and OTLP/NDJSON export.
- **Web Console v4 (`web/`)** (`#74`)
  - Added Event Pipes Manager & Saga Orchestrator Monitor tab rebuilt into the single-binary `web/dist/index.html` bundle.
- **Automated Multi-Platform Release Workflow (`.github/workflows/release.yml`)** (`#81`)
  - Matrix release builds for `x86_64-unknown-linux-gnu` and `aarch64-apple-darwin` with `.tar.gz` + `.sha256` checksums and automated GHCR Docker image publishing.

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
