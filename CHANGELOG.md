# Changelog

All notable changes to **Chaski** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Upgrade notes
- A broker without an administrator credential now listens on loopback only. Set `CHASKI_STREAM_ADMIN_TOKEN_FILE`, or `CHASKI_ALLOW_INSECURE_LISTEN=true` on an isolated network.
- `x-client-cert-subject` counts only together with `CHASKI_MTLS_PROXY_SECRET`.
- Once enforcement is on, every route needs a credential, including metrics and API descriptions. Give Prometheus a key with the `metrics` role.
- Audit chains that an earlier version restarted contain a real break, which verification now reports.
- With enforcement on, `/ai/v1/*` accepts AI Gateway virtual keys and administrators, not other API keys.
- The default durability is now comparable to Kafka's: no publication waits for a disk sync unless you ask for it. Deduplication receipts of streams without `sync_on_publish` used to be synced one by one and now follow the background sync of their events. See [durability levels](docs/guides/runtime.md#durability-levels).
- `CHASKI_AUDIT_DURABILITY=required` makes each authorized publish wait until its audit entry is on disk. It is then refused with 503 if the audit log is unavailable or overloaded, and with 507 if storage is full. The restricted profile always does this.
- MCP upstreams on private addresses need `allow_private_urls`.
- With enforcement on, creating a schedule through MCP needs an administrator role in the namespace, as creating a pipe does.
- Back up `security.redb` before upgrading. PII subject keys move to a new layout that 1.3.0 cannot read.
- The Helm chart needs the `chaski-credentials` Secret and installs a NetworkPolicy.
- Two append lanes are on by default in standalone brokers. `CHASKI_SEGMENT_WRITERS=0` turns them off.
- Recreate webhooks, schedules and AI Gateway keys registered with an unreleased build of `main` after 1.3.0. They were kept in other files.

### Security
- HTTP, gRPC, MCP and A2A share one authentication boundary. Routes without a rule need a global administrator.
- Every external event passes the same authorization, guardrail, provenance and PII checks, whichever protocol carries it.
- API keys, policies, enforcement and the audit chain survive restarts. Audit verification covers the whole chain.
- Tool sandbox policies apply to the authenticated agent. MCP and A2A callers stay inside their namespaces.
- Outbound requests check the address after DNS resolution. The egress firewall reads URLs with the parser of the HTTP client, which closes a bypass with a backslash.
- PII subject IDs are limited to 256 bytes, and a new subject no longer rewrites the keys of all others.
- An AI Gateway key could skip its budget, model list and namespace with extra spaces in the `Authorization` header.
- AI calls reserve budget for the prompt and `max_tokens`, and are charged even if a guardrail withholds the answer or the client disconnects.
- History reads stay within 8 MiB on streams with many partitions. Finished tasks are forgotten once 20,000 tasks are in memory.
- Raft peer RPCs need a shared secret outside an open loopback cluster.
- A replayed inbound webhook is deduplicated.
- MCP listings leave out streams, schedules and pipes the caller may not read. Requesting a human approval over MCP is limited to the caller's namespace.

### Fixed
- A write that failed on a full disk could corrupt the partition, and the events stored after it could be lost at the next restart. A failed append is now undone.
- A failed write no longer stops its append lane. With lanes on, publishing used to fail until the next restart, even after space was freed.
- With `sync_on_publish`, an event needs one disk sync instead of two, and consecutive syncs are faster because the space is written ahead. Versions before this one treat that space as a damaged end after a crash, and cut it off.
- The background sync no longer holds the partition, so publishing goes on while the disk works.
- After a power loss, a consumer group ahead of the log no longer skips new events, and an event that was lost can be published again.
- After a failed disk sync, the partition refuses writes until the broker restarts.
- A partition damaged before intact events refuses to open instead of dropping them. Bytes removed from a damaged end are kept in a separate file.
- A segment file cut short during creation, or index files that cannot be written, no longer keep the broker from starting.

### Added
- [Action ledger](docs/guides/action-ledger.md): an agent asks before an action with external effects. If it disappears without reporting, the action is marked uncertain and is not repeated until someone has checked. Available over HTTP, in the Python client and as the MCP tools `chaski_action_begin`, `chaski_action_finish` and `chaski_action_resolve`.
- [Stream forks](docs/guides/stream-forks.md): an agent works on a private copy of a stream from any earlier event, then promotes the result or lets it expire. Available over HTTP and as the MCP tools `chaski_fork_stream` and `chaski_promote_fork`.
- Storage limits: disk pressure thresholds, namespace and stream quotas (`CHASKI_STORAGE_LIMITS`). A refused write returns HTTP 507 or gRPC `RESOURCE_EXHAUSTED`.
- Webhooks, schedules, pipes, inbound webhook sources, MCP triggers and AI Gateway keys survive restarts.
- The web console has a sign-in page.
- Experimental cluster settings from the environment: `CHASKI_CLUSTER_NODE_ID`, `CHASKI_CLUSTER_PEERS`, `CHASKI_CLUSTER_QUORUM`.
- Index files of the active segment stay open between writes, and `CHASKI_COMMIT_LINGER_US` also applies to append lanes.
- `/openapi.json` declares authentication and now covers every public route, including API keys, policies and schemas. Two `/contracts` operations that never existed are gone.
- GitHub Actions are pinned by commit. Releases include an SBOM and build provenance.

## [1.3.0] - 2026-12-15

### Added
- **Event-Driven DAG Workflow Orchestrator (`chaski-agents`, `chaski-server`)** (`#142`)
  - Deterministic Kahn topological sorting with cycle/self-loop detection, automatic parallel fan-out (`ready_nodes`), dependency-driven fan-in (`newly_ready`), failure propagation (`skipped`), and event-sourced audit trail (`_sys.dags`).
  - Endpoints: `GET/POST /admin/v1/dags`, `GET /admin/v1/dags/{id}`, `POST /admin/v1/dags/{id}/nodes/{node_id}/{start,complete,fail}`.
- **Versioned Agent Prompt Registry (`chaski-agents`, `chaski-server`)** (`#143`)
  - Immutable prompt versions with automatic `{{variable}}` extraction, SHA-256 content pinning, mutable aliases (`production`, `canary`, `staging`), strict/lenient rendering, audit trail (`_sys.prompts`), and direct exposure in `/llmapi.json`.
  - Endpoints: `GET/POST /admin/v1/prompts`, `GET /admin/v1/prompts/{name}`, `PUT /admin/v1/prompts/{name}/aliases/{alias}`, `POST /admin/v1/prompts/{name}/render`.
- **Native AsyncAPI 3.0 & LLMAPI / `llms.txt` Discovery (`chaski-server`)** (`#152`, `#153`)
  - `GET /asyncapi.json` & `POST /v1/asyncapi/import` for dynamic AsyncAPI 3.0.0 export and idempotent stream/schema provisioning.
  - `GET /llmapi.json`, `GET /llms.txt`, and `GET /llms-full.txt` unifying MCP tools, agents, prompts, channels, and security policies for LLM/agent self-discovery.
- **SSRF & Egress Firewall (`chaski-auth`, `chaski-server`)** (`#147`)
  - Blocks private/loopback/link-local/cloud-metadata (`169.254.169.254`, `metadata.google.internal`), CGNAT, and IPv4-mapped private IPv6 targets across outbound webhooks and MCP proxy registration, with HTTP 3xx redirect bypass disabled and live policy API (`GET/PUT /admin/v1/auth/egress`, `POST /admin/v1/auth/egress/check`).
- **Data-Plane Secret Redaction & Indirect Prompt-Injection Guardrails (`chaski-auth`, `chaski-server`)** (`#148`)
  - Inspects event payloads before persistence with configurable `off`/`audit`/`redact`/`block` modes for AWS/OpenAI/Anthropic/GitHub/Stripe/Slack/JWT/PEM secrets and indirect prompt-injection signatures (`GET/PUT /admin/v1/auth/guardrails`, `POST /admin/v1/auth/guardrails/scan`).
- **Python & TypeScript SDK Parity (`sdks/`)** (`#144`)
  - Full zero-dependency wrappers in Python and TypeScript for DAGs, Prompts, AsyncAPI, LLMAPI, Egress Firewall, and Data-Plane Guardrails.

### Fixed
- Aligned `examples/edaa-support-triage/run_triage_demo.py` with `ChaskiClient.publish()` argument order and `ChaskiError` handling (`#155`).

## [1.2.0] - 2026-12-14

### Added
- **Web Console v7 (`web/`)** (`#135`)
  - Added **Webhooks & Canary** tab (`web/src/WebhooksAndCanaryV7.tsx`) for managing Outbound HTTP Push Webhooks (with live delivered/failed counts), Weighted Canary A/B Version Splits, and Portable NDJSON Stream Snapshot export & idempotent restore (`web/dist/index.html` 336.11 kB, 94.39 kB gzip).
- **Python & TypeScript SDK + OpenAPI 3.1 Parity (`sdks/`, `chaski-server`)** (`#136`)
  - Added typed wrappers and OpenAPI 3.1 endpoints for Outbound Webhooks (`create_webhook`, `list_webhooks`, `delete_webhook`), Stream Snapshots (`export_snapshot`, `restore_snapshot`), and Canary Policies (`set_canary_policy`, `list_canary_policies`, `delete_canary_policy`).
- **CLI Commands for Webhooks, Snapshots & Canary Splits (`chaski-cli`)** (`#137`)
  - Added `chaski webhook {list,create,delete}`, `chaski snapshot {export,restore}`, and `chaski canary {list,set,delete}`.

## [1.1.0] - 2026-12-14

### Added
- **Native Outbound Webhook Push Subscriptions (`chaski-server`)** (`#128`)
  - `OutboundWebhookEngine` delivering stream events via HTTP `POST` with wildcard `event_type_filter`, anti-replay `X-Chaski-Signature-256` (`t=<ts>,v1=<hmac>`) signing, exponential backoff retries, and live delivery telemetry (`GET/POST /admin/v1/webhooks`, `DELETE /admin/v1/webhooks/{id}`).
- **Stream Snapshots & Portable NDJSON Restore API (`chaski-server`)** (`#129`)
  - `GET /admin/v1/streams/{ns}/{name}/snapshot` (`application/x-ndjson`) and idempotent `POST /admin/v1/streams/{ns}/{name}/restore` preserving full `CloudEvents` metadata, headers, and payload for disaster recovery, migration, and golden eval datasets.
- **Weighted Canary & A/B Traffic Splitting by Agent Version (`chaski-agents`, `chaski-server`)** (`#130`)
  - `CanaryPolicy` with GCD-reduced smooth weighted version routing in `AgentRegistry::route_capability` (respecting circuit breakers and concurrency caps), exposed at `GET/POST /admin/v1/agents/canary` and `DELETE /admin/v1/agents/canary/{ns}/{capability}`.

## [1.0.0] - 2026-12-14

### General Availability
Chaski `v1.0.0` marks the first stable General Availability release of the single-binary **Event-Driven Agentic Architecture (EDAA)** runtime in Rust (`Apache-2.0`, zero `unsafe`, air-gap ready).

### Added since `v0.9.0`
- **Complete v1.0 SDK & OpenAPI 3.1 Parity (`sdks/python`, `sdks/typescript`, `chaski-server`)** (`#124`)
  - Added typed wrappers and OpenAPI 3.1 paths for Outbox Batch Flush (`outbox_flush`), Consumer Inbox Deduplication (`inbox_claim`, `inbox_stats`), and Agent Health Circuit Breakers (`agent_circuit_status`, `agent_record_failure`, `agent_record_success`, `agent_reset_circuit`).
- **v1.0.0 GA Release Cut (`#125`)**
  - Unified `1.0.0` versioning across all 12 Rust crates, Python SDK, TypeScript SDK, Helm Chart, 3-node Raft Docker Compose, and `README.md`, with automated multi-platform binaries (`x86_64-unknown-linux-gnu`, `aarch64-apple-darwin`) + SHA-256 checksums + GHCR Docker image (`ghcr.io/roanbrasil/chaski:v1.0.0`).

## [0.9.0] - 2026-12-14

### Added
- **Broker-Managed Outbox Batch Flush & Consumer Inbox Deduplication (`chaski-core`, `chaski-server`)** (`#116`)
  - `POST /v1/namespaces/{ns}/streams/{stream}/outbox/flush` for idempotent batch publishing of transactional outbox rows with per-item `published`/`deduplicated`/`error` reporting.
  - `InboxStore` exposed via `POST /admin/v1/inbox/{consumer_group}/claim` and `GET /admin/v1/inbox/{consumer_group}/stats` for TTL-bounded `(source, event_id)` duplicate absorption.
- **Agent-Level Health Circuit Breakers & Auto-Quarantine (`chaski-agents`, `chaski-server`)** (`#117`)
  - Per-agent `CircuitState::{Closed, Open, HalfOpen}` in `AgentRegistry` automatically skipping quarantined agents in `route_capability` and `route_semantic`.
  - REST endpoints: `GET /admin/v1/agents/{ns}/{agent_id}/circuit`, `POST .../health/failure`, `POST .../health/success`, `POST .../circuit/reset`.
- **Production Deployment Pack (`deploy/`)** (`#118`)
  - Added 3-node Raft `deploy/docker-compose.cluster.yml` and updated Helm chart (`deploy/helm/chaski/`) to `0.9.0`.
- **README.md Overhaul (`README.md`)** (`#119`)
  - Updated root documentation with full v0.9.0 capability matrix, Docker/Binary/Cargo/Cluster quickstarts, EDAA Support-Triage demo, and SDKs.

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
