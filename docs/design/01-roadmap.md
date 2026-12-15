# Chaski — Implementation Roadmap

> **Workflow:** One phase per branch (`phase-N/<slug>`) and Pull Request.  
> **Quality Gate (Every Phase):** `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo deny check`, unit + property/integration tests, runnable example, updated docs, and recorded Criterion benchmark results in `docs/benchmarks/`.

---

## Phase Overview

| Phase | Milestone | Primary Crates / Dirs | Status |
| :---: | :--- | :--- | :--- |
| **0** | Architecture, Roadmap, Workspace Skeleton & CI | `docs/design/`, `Cargo.toml`, `.github/` | **Done** (`v0.1.0`) |
| **1** | Core Log, gRPC, HTTP/SSE, CLI & Rust Client | `chaski-proto`, `chaski-log`, `chaski-core`, `chaski-server`, `chaski-cli`, `chaski-client` | **Done** (`v0.2.0`) |
| **2** | Contract-First Schema Registry | `chaski-schema` | **Done** (`v0.2.0`) |
| **3** | Agent Layer, Task FSM, Interceptors & HITL | `chaski-agents`, `chaski-core` | **Done** (`v0.2.0`) |
| **4** | Built-in AI Gateway | `chaski-gateway-ai` | **Done** (`v0.2.0`) |
| **5** | Native MCP Gateway (`2026-07-28`) | `chaski-gateway-mcp` | **Done** (`v0.2.0`) |
| **6** | Native A2A Gateway (`v1.0`) | `chaski-gateway-a2a` | **Done** (`v0.2.0`) |
| **7** | Security: AuthN, RBAC, Namespaces & Audit | `chaski-auth` | **Done** (`v0.2.0`) |
| **8** | Observability, Causation Graph & Replay | `chaski-server`, `chaski-core`, `chaski-cli` | **Done** (`v0.2.0`) |
| **9** | Web Console, Python & TS SDKs, Patterns & Deploy | `web/`, `sdks/`, `examples/`, `deploy/` | **Done** (`v0.2.0`) |
| **10** | Raft Clustering & Replication | `chaski-log`, `chaski-server` | **Done** (`v0.4.0`) |
| **11** | Recurring Scheduler, Semantic Routing/Cache, OTLP Export, Vector Memory, Stream Query & Event Pipes | `chaski-core`, `chaski-agents`, `chaski-server` | **Done** (`v0.3.0`–`v0.5.0`) |
| **12** | Event-Sourced Sagas, Coalescing Windows, Scatter-Gather, Context Compiler, Reflection Loop & OpenAPI 3.1 | `chaski-core`, `chaski-agents`, `chaski-server` | **Done** (`v0.6.0`) |
| **13** | Eval Drift Gate, Two-Phase Budget Guard, Outbox/Inbox Dedup, Agent Circuit Breakers, Outbound Webhooks, Snapshots & Canary Splits | `chaski-core`, `chaski-agents`, `chaski-server`, `web/`, `sdks/` | **Done** (`v0.7.0`–`v1.2.0`) |
| **14** | DAG Workflow Orchestrator & Versioned Prompt Registry (`#142`, `#143`, `#144`) | `chaski-agents`, `chaski-server`, `chaski-gateway-mcp` | **Next Up (`v1.3.0`)** |

---

## Detailed Phase Plan & Exit Criteria

### Phase 0 — Design & Workspace Foundation *(Current)*
- **Deliverables:** `docs/design/00-architecture.md`, `docs/design/01-roadmap.md`, 12-crate workspace skeleton, `deny.toml`, GitHub Actions CI (`fmt`, `clippy`, `test`, `MSRV`, `cargo-deny`), GitHub repository & feature issues.
- **Exit Criteria:** Architecture and open questions approved by maintainer; CI green on `main`.

### Phase 1 — Core Event Log, gRPC/HTTP APIs, CLI & Rust Client
- **Deliverables:**
  - `chaski-log`: `LogStore` trait, append-only segments with CRC32C, `.idx`/`.tix`, configurable `fsync` (`always`/`interval`/`os`), retention (time/size), key compaction, replay by sequence/timestamp, `redb` metadata store.
  - `chaski-core`: CloudEvents agent envelope, durable consumer groups, ack/nack, visibility timeout, exponential backoff redelivery, DLQ, idempotent publish, partition-key ordering, delayed/scheduled messages, TTL, request-reply & streaming replies.
  - `chaski-proto` & `chaski-server`: Native `tonic` gRPC API (including bidi streaming) + HTTP/SSE/WebSocket endpoints + single-file TOML config with env overrides.
  - `chaski-cli` & `chaski-client`: `chaski server`, `streams`, `consumers`, `tail`, plus ergonomic Rust async client.
- **Exit Criteria:**
  - Property tests (`proptest`) verifying log ordering, index equivalence, compaction, and idempotency.
  - Crash-recovery tests spawning `chaski-server` and sending `SIGKILL` mid-write, asserting zero corruption and exact durability per fsync mode.
  - Criterion benchmarks (publish throughput & p50/p99 latency across fsync modes) recorded in `docs/benchmarks/phase-1.md`.
  - Runnable Rust pub/sub + request-reply example.

### Phase 2 — Schema Registry & Broker-Side Validation
- **Deliverables:**
  - `SchemaFormat` trait implemented sequentially for **JSON Schema**, then **Avro**, then **Protobuf**.
  - Subjects, versions, references/imports, soft delete, contract metadata (owner, description, deprecation, tags, PII markers).
  - Compatibility modes (`NONE`, `BACKWARD`, `FORWARD`, `FULL` + `_TRANSITIVE`) enforced at registration.
  - Broker-side publish validation (reject invalid payloads unless `schemaless = true`), `x-chaski-schema-id` header.
  - Confluent-compatible Schema Registry REST API + `chaski schema {register,diff,check-compat,lint}` CLI commands.
- **Exit Criteria:**
  - Property tests for compatibility transitivity across all three formats.
  - Integration tests verifying Confluent client compatibility and broker publish rejection.
  - Runnable schema-evolution example.

### Phase 3 — Agent Registry, Capability Routing, Task FSM, Interceptors & Shared State
- **Deliverables:**
  - Agent Registry (`AgentCard`, heartbeats, concurrency limits) + capability-based router (load balancing + `SemanticRouter` plugin trait).
  - Task Lifecycle FSM (`SUBMITTED`, `WORKING`, `INPUT_REQUIRED`, `AUTH_REQUIRED`, `COMPLETED`, `FAILED`, `CANCELED`, `REJECTED`), streaming partial artifacts, cascading child cancellation & timeout propagation.
  - Publish & delivery interceptor chain: schema, loop detection (`hop_count` + `causation_id` cycle), deadline, budget, rate limit, PII policy, custom plugin trait.
  - Human-in-the-Loop (HITL) approval streams pausing/resuming tasks.
  - Versioned KV store (CAS + watch) and content-addressed Object Store.
- **Exit Criteria:**
  - State machine transition tests (including invalid transition rejection & cascading cancel).
  - Loop-detection & budget-exhaustion integration tests.
  - Runnable multi-agent orchestrator + HITL approval example.

### Phase 4 — Built-in AI Gateway
- **Deliverables:**
  - OpenAI-compatible HTTP endpoints (`/ai/v1/chat/completions`, `/embeddings`, `/models`) with SSE streaming.
  - `LlmProvider` trait + adapters: OpenAI-compatible, Anthropic, Ollama, vLLM.
  - Routing rules, fallback chains, retries, timeouts, load balancing, circuit breaker.
  - Virtual keys per agent/team; AEAD-encrypted provider secrets at rest.
  - Token & USD cost accounting enforced against envelope `Budget`; rate limits & quotas.
  - Exact-match cache + `SemanticCache` plugin trait; pre/post guardrails (PII redaction, injection heuristics, output schema validation).
  - Audit events emitted to `_sys.audit.llm` (payload capture off by default).
- **Exit Criteria:**
  - Mock-provider integration tests covering fallback, circuit breaker, budget exhaustion, streaming, and guardrails.
  - Runnable example pointing a standard OpenAI client at Chaski AI Gateway with local Ollama/mock provider.

### Phase 5 — Native MCP Gateway (`2026-07-28`)
- **Deliverables:**
  - Chaski as an **MCP Server** (stateless Streamable HTTP, `server/discover`, `subscriptions/listen`, `io.modelcontextprotocol/tasks`) exposing publish, request, subscribe, task query, agent list, and schema lookup tools.
  - Chaski as an **MCP Proxy** registering external MCP servers (HTTP & stdio) as broker capabilities with per-agent allowlists, OAuth/token auth, rate limits, and `_sys.audit.mcp` audit events.
- **Exit Criteria:**
  - Protocol conformance tests against MCP `2026-07-28` request/response fixtures.
  - End-to-end example connecting an MCP client to Chaski and invoking a proxied external MCP tool with audit verification.

### Phase 6 — Native A2A Gateway (`v1.0`)
- **Deliverables:**
  - Server side: expose internal agents via `/.well-known/agent-card.json` (with JWS signing), JSON-RPC 2.0 + HTTP+JSON + SSE streaming + push notifications (with SSRF protection), 1-to-1 Task FSM mapping.
  - Client side: register external A2A v1.0 agents as internal Chaski capabilities.
- **Exit Criteria:**
  - Conformance tests against A2A `v1.0` Agent Card and Task lifecycle specs.
  - End-to-end example of an external A2A client invoking an internal Chaski agent and vice versa.

### Phase 7 — Security, AuthN/AuthZ, Namespaces & Tamper-Evident Audit
- **Deliverables:**
  - mTLS, JWT/OIDC, and Argon2id API key authentication; verified `sender` identity stamping.
  - Fine-grained RBAC/ACL engine across streams, capabilities, schema subjects, AI Gateway routes, and MCP tools.
  - Hard namespace multi-tenancy isolation.
  - Hash-chained tamper-evident `_sys.audit.*` streams + `chaski audit verify` CLI.
- **Exit Criteria:**
  - Security integration test suite (cross-tenant denial, spoofed sender rejection, SSRF blocklist, tampered audit segment detection).

### Phase 8 — Observability, Causation Graph & Replay
- **Deliverables:**
  - Full OpenTelemetry traces, metrics, and structured logs; W3C `traceparent` propagated across gRPC, HTTP, A2A, MCP, and LLM hops; `/metrics` Prometheus endpoint.
  - Queryable Causation Graph API per `task_id`.
  - Replay engine & `chaski replay` CLI to re-execute tasks from historical event streams for debugging and evaluation.
- **Exit Criteria:**
  - Trace continuity test verifying a single trace spans publish → agent → LLM → MCP → completion.
  - Runnable task replay & evaluation example.

### Phase 9 — Embedded Web Console, Polyglot SDKs, Reference Patterns & Deployment
- **Deliverables:**
  - **Embedded Web Console (`web/`):** Full React + TypeScript SPA embedded in `chaski-server` — Streams Explorer & Live Tail, Tasks & interactive Causation Graph, HITL Approval Queue, Agent Registry, Schema Browser & Diff, AI Gateway Cost/Quota Dashboard, and Replay UI.
  - **Python & TypeScript SDKs** (`sdks/python`, `sdks/typescript`) generated from `chaski-proto` with ergonomic async wrappers.
  - **Reference Pattern Examples (`examples/`):** Orchestrator-Worker, Choreography, Blackboard, Contract-Net Bidding, and Saga with Compensation.
  - **Operations (`deploy/`):** Multi-stage distroless `Dockerfile`, Helm chart, `systemd` unit, and production config guide.
- **Exit Criteria:**
  - Web Console E2E smoke tests + embedded single-binary verification (`chaski-server` serves `/ui` with zero external files).
  - Python & TypeScript SDK integration tests against live `chaski-server`.
  - All 5 agentic pattern examples run and pass in CI.

### Phase 10 — Raft Clustering & Replication
- **Deliverables:**
  - `RaftSequencer` backed by `openraft` replicating both stream segments and `redb` metadata state machine.
  - Cluster membership management (join, leave, leader transfer), snapshot installation, and linearizable reads where required.
- **Exit Criteria:**
  - 3-node cluster chaos tests (leader kill, network partition, rolling restart) with zero acknowledged data loss.
  - Cluster throughput/latency benchmarks recorded in `docs/benchmarks/phase-10.md`.

---

## Deliberately Deferred (Post-v1)

- **Kafka wire-protocol compatibility** — Chaski's native CloudEvents + Agent Envelope semantics do not map cleanly to Kafka's raw byte framing without leaky abstractions.
- **Multi-region active-active replication** — Single-cluster Raft (Phase 10) is the v1 ceiling; geo-replication is deferred to v2.
- **Built-in vector database / embedding model hosting** — Semantic routing and semantic caching are exposed as pluggable traits; operators bring their own embedding endpoint or plugin.
- **Custom WASM interceptor sandbox** — v1 supports in-process Rust trait plugins and external webhook/gRPC interceptors; WASM sandboxing is deferred to v2.
