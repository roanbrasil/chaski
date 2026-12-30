# Chaski — Architecture & System Design

> **Status:** Phase 0 Draft (Pending Approval)  
> **License:** Apache-2.0  
> **MSRV:** Rust `1.88` (Edition `2024`)  
> **Pinned External Specifications:**
> - **Agent2Agent (A2A):** `v1.0` ([`a2aproject/A2A`](https://github.com/a2aproject/A2A))
> - **Model Context Protocol (MCP):** `2026-07-28` ([`modelcontextprotocol.io`](https://modelcontextprotocol.io)) *(with optional compatibility shim for `2025-11-25`)*
> - **CloudEvents:** `v1.0.2` ([`cloudevents.io`](https://cloudevents.io))

---

## 1. Vision & Design Principles

**Chaski** is a single-binary, self-hosted event broker built specifically for fleets of AI agents. Named after the Inca relay messengers, Chaski serves as the runtime for **Event-Driven Agentic Architecture (EDAA)**, unifying:

1. **Durable Event Log** — partitioned append-only streams, consumer groups, replay, and request-reply.
2. **Contract-First Schema Registry** — JSON Schema, Avro, and Protobuf validation with Confluent-compatible REST API.
3. **Agent Runtime Layer** — agent cards, capability routing, task lifecycle state machines, human-in-the-loop (HITL) approvals, interceptors, and shared KV/object state.
4. **Built-in AI Gateway** — OpenAI-compatible LLM proxy with routing, fallbacks, token/cost budget enforcement, and guardrails.
5. **Native Protocol Gateways** — bidirectional **A2A v1.0** and **MCP 2026-07-28** gateways.
6. **Embedded Web Console** — real-time UI compiled into the binary for streams, tasks, causation graphs, schemas, agents, approvals, and LLM spend.

### Non-Negotiable Principles

| Principle | Architectural Consequence |
| :--- | :--- |
| **Single binary, single node first** | All subsystems run in-process inside `chaski-server` (including the Web Console via embedded static assets). Storage and sequence assignment are abstracted behind traits so Raft replication (Phase 10) is additive without rewriting upper layers. |
| **Contracts first** | Every publish is validated against its stream's registered schema unless the stream is explicitly configured with `schemaless = true`. |
| **Everything is an event** | LLM calls, MCP tool invocations, task state transitions, HITL approvals, and auth/policy decisions are appended to internal system audit streams (`_sys.*`) and can be replayed. |
| **Air-gap ready, zero telemetry** | No outbound phone-home, no required cloud services; local LLM providers (Ollama, vLLM) are first-class. |
| **Untrusted payload boundary** | Message payloads may carry prompt injections. Broker routing, interceptors, authz, and state transitions **only** inspect authenticated headers/envelope metadata — never free-form payload text (except explicitly configured guardrail plugins running in bounded evaluators). |
| **Extensible via traits** | `LogStore`, `StateStore`, `SchemaFormat`, `Interceptor`, `LlmProvider`, `Guardrail`, `SemanticRouter`, and `AuthProvider` are all pluggable Rust traits. |

### Non-Goals for v1
- Competing with Apache Kafka on raw multi-GB/s throughput.
- Kafka wire-protocol compatibility.
- Multi-region active-active replication.

---

## 2. High-Level Component Architecture

```mermaid
flowchart TB
    subgraph Clients["Clients & External Ecosystem"]
        SDK["SDKs (Rust / Python / TS)"]
        CLI["chaski CLI"]
        Browser["Web Console (Browser)"]
        ExtA2A["External A2A Agents"]
        ExtMCP["External MCP Servers & Clients"]
        AgentFW["Agent Frameworks (OpenAI SDK)"]
    end

    subgraph Edge["Protocol & Gateway Layer (chaski-server)"]
        GRPC["Native gRPC API (tonic)"]
        HTTP["HTTP / SSE / WebSocket + Admin REST"]
        UI["Embedded Web Console (SPA)"]
        SRAPI["Confluent-Compatible Schema REST"]
        AIGW["AI Gateway (chaski-gateway-ai)"]
        A2AGW["A2A v1.0 Gateway (chaski-gateway-a2a)"]
        MCPGW["MCP 2026-07-28 Gateway (chaski-gateway-mcp)"]
    end

    subgraph Core["Broker Core & Security"]
        Auth["AuthN / RBAC / Namespaces (chaski-auth)"]
        IC["Interceptor Chain (chaski-core)"]
        SR["Schema Registry (chaski-schema)"]
        AgentLayer["Agent Registry, Capability Router, Task FSM, HITL (chaski-agents)"]
        CG["Consumer Groups, Redelivery & DLQ (chaski-core)"]
        Obs["OTel Traces, Metrics, Causation Graph & Replay"]
    end

    subgraph Storage["Storage Layer (chaski-log)"]
        LogTrait["LogStore Trait (Raft-ready Sequencer)"]
        Seg["Append-Only Segments + Sparse Index + CRC32C"]
        Meta["Embedded Metadata / KV / Object Store (redb)"]
        Audit["Tamper-Evident Hash-Chained Audit Log"]
    end

    SDK --> GRPC
    CLI --> GRPC
    CLI --> HTTP
    Browser --> UI
    UI --> HTTP
    AgentFW --> AIGW
    ExtA2A <--> A2AGW
    ExtMCP <--> MCPGW

    GRPC --> Auth
    HTTP --> Auth
    SRAPI --> Auth
    AIGW --> Auth
    A2AGW --> Auth
    MCPGW --> Auth

    Auth --> IC
    IC --> SR
    IC --> AgentLayer
    IC --> LogTrait
    AgentLayer --> LogTrait
    AgentLayer --> Meta
    CG --> LogTrait
    AIGW --> LogTrait
    A2AGW --> AgentLayer
    MCPGW --> AgentLayer
    MCPGW --> LogTrait

    LogTrait --> Seg
    LogTrait --> Meta
    Auth --> Audit
    Audit --> Seg
    Core --> Obs
```

---

## 3. Data Flows

### 3.1 Message Publish Flow

```mermaid
sequenceDiagram
    autonumber
    participant P as Publisher (Agent / SDK)
    participant API as gRPC / HTTP Edge
    participant Auth as chaski-auth (AuthN/RBAC)
    participant IC as Interceptor Chain
    participant SR as chaski-schema
    participant Log as chaski-log (LogStore)
    participant Fan as Live Subscribers / CGs

    P->>API: Publish(CloudEvent Envelope + Payload)
    API->>Auth: Verify identity (mTLS/JWT/API Key) + check stream:publish ACL
    Auth-->>API: Principal(namespace, agent_id, roles)
    API->>IC: Run on_publish interceptors (rate limit, hop_count, cycle, deadline, budget, PII)
    IC->>SR: Validate payload against schema_id (unless stream is schemaless)
    SR-->>IC: Valid (normalized schema_id + PII field tags)
    IC->>Log: Append(stream, partition_key, idempotency_key, frame)
    Note over Log: Check idempotency cache (msg_id).<br/>Assign monotonic (term, sequence).<br/>Write framed record + CRC32C.<br/>Apply fsync policy.
    Log-->>API: Ack(sequence, timestamp, deduplicated: bool)
    Log--)Fan: Notify waiting subscribers & consumer group dispatchers
    API-->>P: PublishResponse(sequence, message_id)
```

### 3.2 Agent Task Lifecycle Flow (Capability Routing + HITL + LLM + Cancellation)

```mermaid
sequenceDiagram
    autonumber
    participant Caller as Caller / A2A Client
    participant Router as Capability Router (chaski-agents)
    participant FSM as Task FSM
    participant Log as Event Log (_sys.tasks & streams)
    participant Worker as Worker Agent
    participant AIGW as AI Gateway
    participant HITL as Human Approver (Web Console / CLI)

    Caller->>Router: SubmitTask(capability="invoice.audit", input, budget, deadline)
    Router->>FSM: Create Task (state=SUBMITTED)
    FSM->>Log: Append TaskSubmitted event
    Router->>Worker: Deliver to healthy agent (least-loaded / concurrency-aware)
    Worker->>FSM: Transition(WORKING)
    FSM->>Log: Append TaskWorking event
    Worker->>AIGW: POST /v1/chat/completions (X-Chaski-Task-Id)
    Note over AIGW: Enforce virtual key, rate limit, task budget, pre/post guardrails
    AIGW->>Log: Append LlmCallAudit event (_sys.audit.llm)
    AIGW-->>Worker: Streamed completion + updated remaining budget
    Worker->>FSM: RequestApproval (state=INPUT_REQUIRED) -> _sys.approvals
    FSM->>Log: Append ApprovalRequested event
    HITL->>FSM: Approve(decision_id) via Web Console / CLI
    FSM->>Log: Append ApprovalResolved event & resume Worker
    Worker->>FSM: Emit partial artifact stream + Transition(COMPLETED)
    FSM->>Log: Append TaskCompleted event
    FSM-->>Caller: Stream partial results & final TaskCompleted
```

---

## 4. Storage Engine & On-Disk Format (`chaski-log`)

### 4.1 Trait Abstraction (Raft-Ready from Day 1)

To ensure Phase 10 (Raft clustering) is purely additive, all writes pass through a narrow `LogStore` trait where sequence numbers are assigned by a `Sequencer` component:

- **Single-node (Phases 1–9):** `LocalSequencer` assigns `(term = 0, sequence = next_u64)` atomically per `(namespace, stream, partition)`.
- **Clustered (Phase 10):** `RaftSequencer` proposes the exact same serialized `LogEntry` to `openraft`, committing `(raft_term, raft_index)` into the same segment writer.

```rust
// Conceptual trait boundary (no implementation in Phase 0)
pub trait LogStore: Send + Sync {
    async fn append(&self, stream: &StreamId, partition: u32, batch: Vec<LogRecord>) -> Result<AppendReceipt>;
    async fn read(&self, stream: &StreamId, partition: u32, from_seq: u64, max_bytes: usize) -> Result<Vec<StoredRecord>>;
    async fn read_by_timestamp(&self, stream: &StreamId, partition: u32, ts_ns: i64, limit: usize) -> Result<Vec<StoredRecord>>;
    async fn truncate_before(&self, stream: &StreamId, partition: u32, seq: u64) -> Result<()>;
    async fn compact_by_key(&self, stream: &StreamId, partition: u32) -> Result<CompactionStats>;
}
```

### 4.2 Directory Layout

```text
<data_dir>/
├── meta.redb                       # Embedded ACID KV store (streams, consumer cursors,
│                                   # schemas, agents, tasks, virtual keys, RBAC, KV state)
├── objects/                        # Content-addressed blob store (SHA-256 sharded)
│   └── ab/cd/<sha256>              # Large agent artifacts / blackboard blobs
└── streams/
    └── <namespace>/
        └── <stream_name>/
            └── p<partition:04>/
                ├── 00000000000000000000.seg   # Append-only data segment
                ├── 00000000000000000000.idx   # Sparse offset index (seq -> file_offset)
                └── 00000000000000000000.tix   # Timestamp index (ts_ns -> seq)
```

### 4.3 Segment Record Binary Framing

Every segment file begins with a 32-byte header:
- `magic: [u8; 8]` = `b"CHASKILG"`
- `format_version: u16` = `1`
- `flags: u16` (compression codec: `0 = none`, `1 = zstd`)
- `base_sequence: u64`
- `created_at_ns: i64`
- `header_crc32c: u32`

Each record is framed as:

```text
+---------------+---------------+---------------+---------------+
| record_len:u32| crc32c: u32   | flags: u16    | reserved: u16 |  (12 bytes)
+---------------+---------------+---------------+---------------+
| raft_term: u64                                                |  (8 bytes)
+---------------------------------------------------------------+
| sequence: u64                                                 |  (8 bytes)
+---------------------------------------------------------------+
| timestamp_ns: i64                                             |  (8 bytes)
+---------------------------------------------------------------+
| ttl_ms: u64 (0 = inherit stream retention)                    |  (8 bytes)
+---------------------------------------------------------------+
| deliver_at_ns: i64 (0 = immediate)                            |  (8 bytes)
+---------------------------------------------------------------+
| key_len: u32  | headers_len:u32| payload_len: u32             |  (12 bytes)
+---------------+---------------+-------------------------------+
| key bytes     | protobuf-encoded EnvelopeHeaders              |
+---------------+-----------------------------------------------+
| payload bytes (opaque; never parsed for broker control flow)  |
+---------------------------------------------------------------+
```

- **Integrity:** `crc32c` (hardware-accelerated via `crc32fast` / `crc32c`) covers every byte from `flags` through the end of `payload`.
- **Index Files (`.idx`, `.tix`):** Fixed-width 16-byte entries (`u64 key`, `u64 value`) appended every `index_interval_bytes` (default `4096`), enabling $O(\log N)$ binary search + short sequential scan. Indexes are derived data and automatically rebuilt from `.seg` files on startup if missing or corrupt.

### 4.4 Delivery, Durability & Crash-Recovery Guarantees

| Guarantee | Specification |
| :--- | :--- |
| **Fsync Policies** | Configurable per broker or per stream: `always` (fsync every commit batch — zero acknowledged data loss on power failure), `interval` (default `10ms` group-commit fsync — bounded loss window), `os` (delegate to OS page cache — max speed for ephemeral/dev streams). |
| **Crash Recovery** | On startup, the active segment is scanned from the last valid index checkpoint. Any torn/partial trailing record (truncated length or CRC32C mismatch) is safely truncated back to the last valid record boundary, and `.idx`/`.tix` are reconciled. Tested with `SIGKILL` mid-write crash tests. |
| **Delivery Semantics** | **At-least-once** delivery for consumer groups. |
| **Idempotent Publish** | Deduplication by `(stream, message_id)` using a bounded sliding window (default 100k IDs or 24h TTL persisted in `meta.redb`). Duplicate publishes return the original `sequence` with `deduplicated = true`. |
| **Ordering** | Strict FIFO ordering per `partition_key` (hashed via `xxhash3` to `partition = hash(key) % num_partitions`). |
| **Consumer Groups** | Durable cursors in `meta.redb`, per-message `ack`/`nack`, configurable `visibility_timeout`, exponential backoff with jitter on redelivery, and automatic routing to `<stream>.dlq` after `max_deliveries`. |
| **Delayed / Scheduled & TTL** | Messages with `deliver_at_ns > now` are held in a persistent time-wheel index in `meta.redb` and promoted to consumers when due. Expired messages (`timestamp + ttl < now`) are skipped on delivery and reclaimed during segment retention sweeps. |
| **Compaction** | Background key-compaction rewrites closed segments retaining only the latest sequence per non-empty `partition_key` (tombstone empty payloads delete keys). |

---

## 5. CloudEvents Agent Envelope Specification

Every message in Chaski is wrapped in a **CloudEvents v1.0.2** envelope extended with first-class agentic attributes.

### Core CloudEvents Attributes
- `specversion`: `"1.0"`
- `id`: UUIDv7 (time-ordered, used for idempotent publish)
- `source`: URI identifying the emitting agent or gateway (e.g., `chaski://ns/default/agent/planner-1`)
- `type`: Event type (e.g., `chaski.task.submitted`, `acme.invoice.parsed`)
- `time`: RFC 3339 / nanosecond UTC timestamp
- `datacontenttype`: e.g., `application/json`, `application/avro`, `application/x-protobuf`
- `subject`: Optional entity/resource subject (often mirrors `partition_key`)

### Chaski Agent Extensions (`chaski*` in CloudEvents / first-class fields in Protobuf)

| Field | Type | Purpose |
| :--- | :--- | :--- |
| `task_id` | `string` (UUIDv7) | Associates the event with a Task lifecycle instance. |
| `parent_task_id` | `string` (optional) | Links child tasks for cascading cancellation, timeouts, and causation trees. |
| `correlation_id` | `string` | Groups related messages (e.g., request-reply or saga). |
| `causation_id` | `string` | `id` of the immediate predecessor event that caused this event. |
| `sender` | `string` | Authenticated agent identity (stamped/verified by broker — never trusted from client blindly). |
| `capability` | `string` | Target capability for capability-based routing (e.g., `code.review`). |
| `hop_count` | `u32` | Monotonically incremented by broker on every agent-to-agent relay; bounded by `max_hops` to halt infinite loops. |
| `deadline` | `Timestamp` | Absolute UTC deadline; propagated to child tasks and enforced by interceptors. |
| `budget` | `Budget` | `{ max_input_tokens, max_output_tokens, max_cost_usd_micros, spent_* }` enforced across hops and LLM calls. |
| `traceparent` | `string` | W3C Trace Context (`00-<trace_id>-<span_id>-<flags>`) propagated across gRPC, HTTP, A2A, MCP, and LLM calls. |
| `schema_id` | `u32` | Global schema registry ID validated on publish; carried in wire header `x-chaski-schema-id`. |
| `reply_to` | `string` (optional) | Address for replies. Publish the reply to it as to a stream. The broker hands it to the waiting request and does not store it. |

---

## 6. API Surface

### 6.1 Native gRPC API (`chaski-proto`, `tonic`)

Packages under `chaski.v1`:
- **`BrokerService`**
  - `Publish(PublishRequest) -> PublishResponse`
  - `PublishStream(stream PublishRequest) -> stream PublishResponse` (bidirectional streaming)
  - `Subscribe(SubscribeRequest) -> stream Delivery`
  - `SubscribeBidi(stream ClientControl) -> stream ServerDelivery` (bidirectional subscribe + ack/nack + flow-control credits)
  - `Ack(AckRequest) -> AckResponse` / `Nack(NackRequest) -> NackResponse`
  - `Request(RequestMessage) -> ResponseMessage` (request-reply)
  - `RequestStream(RequestMessage) -> stream ResponseMessage` (streaming replies)
- **`AdminService`**
  - Stream CRUD, retention/compaction triggers, consumer group inspection & cursor reset, namespace & RBAC management, replay jobs.
- **`AgentService`**
  - `RegisterAgent`, `Heartbeat`, `DeregisterAgent`, `ListAgents`, `RouteCapability`
  - `SubmitTask`, `GetTask`, `CancelTask`, `WatchTask`, `TransitionTask`, `ResolveApproval`
  - `GetCausationGraph`, `ReplayTask`
- **`StateService`**
  - Versioned KV (`Get`, `Put` with CAS `expected_version`, `Delete`, `WatchPrefix`) and Object Store (`PutObject`, `GetObject`, `DeleteObject`).

### 6.2 HTTP, SSE, WebSocket & Admin REST (`axum`)

| Surface | Base Path | Protocol |
| :--- | :--- | :--- |
| **HTTP Event Publish / Request** | `/v1/namespaces/{ns}/streams/{stream}/events` | HTTP/JSON + CloudEvents binary/structured modes |
| **Live Stream Tail / Subscribe** | `/v1/namespaces/{ns}/streams/{stream}/subscribe` | SSE (`text/event-stream`) & WebSocket (`/ws/...`) |
| **Admin REST API** | `/admin/v1/...` | JSON REST (streams, consumers, agents, tasks, approvals, replay, namespaces, RBAC, config) |
| **Schema Registry REST** | `/subjects/...`, `/schemas/ids/{id}`, `/config/...`, `/compatibility/...` | **Confluent Schema Registry v7-compatible** REST API |
| **AI Gateway** | `/ai/v1/chat/completions`, `/ai/v1/embeddings`, `/ai/v1/models` | **OpenAI-compatible** HTTP + SSE streaming |
| **A2A Gateway** | `/.well-known/agent-card.json`, `/a2a/v1/...` | **A2A v1.0** (JSON-RPC 2.0, HTTP+JSON REST, SSE) |
| **MCP Gateway** | `/mcp` | **MCP 2026-07-28** Stateless Streamable HTTP + `subscriptions/listen` |
| **Observability** | `/metrics`, `/healthz`, `/readyz` | Prometheus exposition format + Kubernetes probes |
| **Embedded Web Console** | `/ui/*` (and `/` redirect) | React + TypeScript SPA embedded into `chaski-server` binary |

### 6.3 Embedded Web Console (`web/`)

To honor the single-binary principle while providing a rich operational experience, the Web Console is built with **TypeScript + React + Vite + Tailwind** and embedded directly into `chaski-server` at compile time (via `rust-embed`, with a `--no-ui` / feature flag option for minimal builds):

- **Overview Dashboard:** Broker health, throughput, active streams, consumer lag, active tasks, LLM spend/token burn rate.
- **Streams & Event Explorer:** Browse namespaces/streams, inspect CloudEvents headers & payloads, publish test events, live SSE tail, and filter by `task_id` / `correlation_id`.
- **Tasks & Causation Graph:** Interactive DAG visualization of `causation_id` / `parent_task_id` across agents, LLM calls, and MCP tool calls; one-click task cancel and **event replay**.
- **Human-in-the-Loop (HITL) Queue:** Real-time inbox of `INPUT_REQUIRED` approval requests with context inspection and Approve/Reject/Comment actions.
- **Agent Registry:** Live agent cards, capabilities, schemas, health heartbeats, concurrency utilization, and A2A/MCP federation status.
- **Schema Registry Browser:** Subjects, version history, visual schema diff, compatibility mode badges, and PII field highlights.
- **AI Gateway Console:** Provider health & circuit breakers, routing/fallback rules, virtual key management, per-agent/per-task token & USD cost breakdown.

---

## 7. Schema Registry Semantics (`chaski-schema`)

All formats implement a unified `SchemaFormat` trait:

```rust
pub trait SchemaFormat: Send + Sync {
    fn format_name(&self) -> &'static str; // "JSON", "AVRO", "PROTOBUF"
    fn parse_and_canonicalize(&self, raw: &str, refs: &[ResolvedRef]) -> Result<CompiledSchema>;
    fn validate(&self, compiled: &CompiledSchema, payload: &[u8]) -> Result<()>;
    fn check_compatibility(&self, old: &CompiledSchema, new: &CompiledSchema, mode: CompatibilityMode) -> Result<CompatibilityReport>;
    fn extract_pii_fields(&self, compiled: &CompiledSchema) -> Vec<PiiFieldPath>;
}
```

- **Formats:**
  1. **JSON Schema** (Draft 2020-12 / Draft-07) — `jsonschema` crate.
  2. **Apache Avro** — `apache-avro` crate.
  3. **Protobuf** (proto2/proto3 descriptors) — `prost-reflect` + `protox`.
- **Subjects & Versioning:** `<stream>-value` (default naming strategy) or custom subject names; monotonically increasing version numbers; global unique `schema_id`; schema references/imports resolved and cycle-checked; soft delete + hard purge.
- **Compatibility Modes:** `NONE`, `BACKWARD`, `FORWARD`, `FULL`, `BACKWARD_TRANSITIVE`, `FORWARD_TRANSITIVE`, `FULL_TRANSITIVE`. Evaluated atomically at registration time.
- **Contract Metadata:** `owner`, `description`, `deprecated` (with sunset notice), `tags`, and `pii_fields` (used by the PII interceptor and AI Gateway guardrails).
- **CI Tooling:** `chaski schema register`, `chaski schema diff`, `chaski schema check-compat`, `chaski schema lint`.

---

## 8. Agent Layer (`chaski-agents`)

- **Agent Registry:** Agents register an `AgentCard` containing `agent_id`, `namespace`, `capabilities` (with input/output `schema_id`s), `model`, `version`, `max_concurrency`, `heartbeat_ttl`, and metadata.
- **Capability Routing:** Matches `envelope.capability` to healthy agents with available concurrency slots using configurable strategies (weighted round-robin, least-in-flight, sticky by `task_id`). Optional `SemanticRouter` trait plugin for embedding-based routing.
- **Task Lifecycle FSM:** Aligned 1-to-1 with **A2A v1.0** canonical task states:
  `SUBMITTED` → `WORKING` ↔ (`INPUT_REQUIRED` | `AUTH_REQUIRED`) → terminal (`COMPLETED` | `FAILED` | `CANCELED` | `REJECTED`).
  - Partial results emitted as append-only artifact chunks on the task stream.
  - Canceling or timing out a parent task automatically emits `CancelTask` commands to all descendant `parent_task_id` tasks.
- **Interceptor Chain:** Ordered pipeline on `on_publish` and `on_deliver`:
  1. `AuthzInterceptor`
  2. `SchemaValidationInterceptor`
  3. `LoopDetectionInterceptor` (checks `hop_count <= max_hops` and detects `causation_id` cycles per `task_id`). For embedders; the server uses the [event chain limit](../guides/agentic-patterns.md#limit-chains-of-events) instead.
  4. `DeadlineInterceptor` (rejects expired tasks)
  5. `BudgetInterceptor` (enforces token/cost ceiling)
  6. `RateLimitInterceptor` (token bucket per agent/stream/capability)
  7. `PiiPolicyInterceptor` (block, redact, or audit fields tagged as PII in schema contract)
  8. Custom user-registered `Interceptor` plugins.
- **Human-in-the-Loop (HITL):** Tasks entering `INPUT_REQUIRED` publish an approval record to `_sys.approvals.<namespace>`. Delivery to the worker resumes only when an authorized human/principal publishes an `ApprovalResolved` event.
- **Shared State:** Versioned KV store (optimistic concurrency via `version` CAS, watchable prefixes) + content-addressed Object Store for blackboard and long-term memory patterns.

---

## 9. Built-in AI Gateway (`chaski-gateway-ai`)

- **OpenAI-Compatible HTTP Surface:** `/ai/v1/chat/completions` (streaming SSE & non-streaming), `/ai/v1/embeddings`, `/ai/v1/models`.
- **Pluggable `LlmProvider` Trait:** Built-in adapters for OpenAI-compatible APIs, Anthropic Messages API, Ollama, and vLLM.
- **Resilience & Routing:** Model alias routing, fallback chains, bounded retries with jitter, per-request timeouts, weighted load balancing, and per-provider circuit breakers.
- **Virtual Keys & Secrets:** Agents authenticate with Chaski virtual keys (`chk_...`); upstream provider API keys are encrypted at rest with AEAD (`XChaCha20-Poly1305` / `AES-256-GCM`) using a master key from env/KMS.
- **Budget & Cost Accounting:** Extracts `X-Chaski-Task-Id` and agent identity; tracks prompt/completion tokens and USD cost against a configurable pricing table and deducts atomically from the task's remaining `Budget`.
- **Caching:** Exact-match response cache (keyed by canonical request hash + model + temperature=0); semantic cache behind a `SemanticCache` trait plugin.
- **Guardrails:** Pluggable `PreCallGuardrail` and `PostCallGuardrail` hooks (built-in PII redaction, prompt-injection heuristic scorer, and output JSON Schema validation).
- **Audit Stream:** Every call emits metadata (`model`, `provider`, `latency_ms`, `tokens`, `cost_micros`, `guardrail_decisions`, `traceparent`, `task_id`) to `_sys.audit.llm`. Raw prompt/completion payload capture is **off by default** and opt-in per namespace.

---

## 10. Pinned External Protocol Gateways

### 10.1 A2A Gateway (`chaski-gateway-a2a`) — Pinned to A2A `v1.0`

- **Specification Reference:** `a2aproject/A2A` **v1.0** (`specification/a2a.proto`, `docs/specification.md`).
- **Server Side (Expose Chaski Agents as A2A):**
  - Serves `/.well-known/agent-card.json` (and per-agent cards at `/a2a/v1/agents/{agent_id}/.well-known/agent-card.json`) with optional JWS signatures.
  - Supports **JSON-RPC 2.0 over HTTP**, **HTTP+JSON REST** and **SSE streaming**. The gRPC binding is not implemented.
  - Maps A2A v1.0 tasks 1-to-1 onto Chaski's Task FSM (`TASK_STATE_SUBMITTED`, `WORKING`, `INPUT_REQUIRED`, `AUTH_REQUIRED`, `COMPLETED`, `FAILED`, `CANCELED`, `REJECTED`).
  - Push notification webhooks validated against an SSRF allowlist and signed with HMAC/JWS.
- **Client Side (Federate External A2A Agents):**
  - Registers external A2A agents by fetching and verifying their `/.well-known/agent-card.json`.
  - Exposes their skills as native Chaski capabilities in the Agent Registry, bridging Chaski tasks to remote A2A servers with full trace propagation and budget tracking.

### 10.2 MCP Gateway (`chaski-gateway-mcp`) — Pinned to MCP `2026-07-28`

- **Specification Reference:** Model Context Protocol **`2026-07-28`** (stateless Streamable HTTP architecture).
  - Implements mandatory `server/discover`, stateless `_meta` capability/version negotiation (`io.modelcontextprotocol/protocolVersion`), routing headers (`Mcp-Method`, `Mcp-Name`), `subscriptions/listen` POST-response streams, and the `io.modelcontextprotocol/tasks` extension.
  - *(Optional compatibility adapter for legacy `2025-11-25` stateful sessions can be enabled via config for older MCP clients/servers.)*
- **Chaski as an MCP Server:** Exposes broker operations as MCP tools (`chaski_publish`, `chaski_request`, `chaski_subscribe`, `chaski_task_status`, `chaski_list_agents`, `chaski_get_schema`) and resources (streams, schemas, agent cards).
- **Chaski as an MCP Proxy:** Registers external MCP servers (Streamable HTTP or local stdio); maps their tools into Chaski capabilities with per-agent allowlists, OAuth 2.1 / token injection (RFC 8707), rate limits, and an audit event in `_sys.audit.mcp` for every tool call.

---

## 11. Security Model & Threat Model (`chaski-auth`)

### 11.1 Security Model
- **Authentication:**
  - **mTLS** (client X.509 certificate CN/SAN mapped to `AgentIdentity`).
  - **JWT / OIDC** (JWKS verification, OAuth 2.1 Resource Indicators RFC 8707).
  - **API Keys / Virtual Keys** (Argon2id hashed at rest, scoped to namespace and permissions).
- **Authorization (RBAC / ACL):** Fine-grained policies over `(namespace, resource_type, resource_name, action)` covering streams, capabilities, schema subjects, AI Gateway routes, MCP tools, and admin operations. Default-deny when auth is enabled.
- **Multi-Tenancy:** Hard namespace isolation across streams, schemas, agent registries, KV/object stores, and audit streams.
- **Tamper-Evident Audit Log:** Every `_sys.audit.*` record includes `prev_hash = SHA-256(prev_record_hash || current_record_bytes)` forming an append-only hash chain verifiable via `chaski audit verify`.

### 11.2 Threat Model (STRIDE + Agentic Threats)

| Threat | Vector | Mitigation |
| :--- | :--- | :--- |
| **Prompt Injection Escalation** | Malicious text inside an event payload attempts to redirect routing, override budgets, or invoke unauthorized tools. | Broker control plane **never** parses payload text for routing, authz, or budgets. All control fields live in typed, broker-verified envelope headers; `sender` is stamped from authenticated credentials. |
| **Infinite Agent / Causation Loops** | Cyclic delegation (`A -> B -> A`) causing runaway LLM spend. | The broker counts how many events led to a new one, from the stored event that `causation_id` names, and refuses it beyond `CHASKI_MAX_EVENT_CHAIN`; `BudgetInterceptor` enforces hard token/USD ceilings per task tree. |
| **Credential / Provider Key Leakage** | Compromised disk or logs expose OpenAI/Anthropic keys. | Provider secrets encrypted at rest (AEAD); virtual keys hashed (Argon2id); payload capture off by default; secrets scrubbed from logs/traces. |
| **Schema Smuggling / Poisoning** | Agent publishes malformed or PII-laden data to downstream agents. | Broker-side schema validation on every publish; compatibility checks block breaking changes; `PiiPolicyInterceptor` enforces redaction/blocking on tagged fields. |
| **SSRF via A2A / MCP Gateways** | Attacker registers internal metadata IPs (`169.254.169.254`, `127.0.0.1`) as A2A push webhooks or external MCP servers. | Outbound HTTP client enforces CIDR blocklists (loopback, link-local, RFC1918 unless explicitly allowlisted) and DNS rebinding protection. |
| **Cross-Tenant Data Leakage** | Agent in namespace A reads streams, schemas, or KV keys in namespace B. | Namespace is part of every storage key prefix and every RBAC check; principals are strictly bound to authorized namespaces. |
| **Audit Log Tampering** | Privileged insider deletes or alters LLM/tool audit events. | Hash-chained audit segments (`prev_hash`) + optional periodic root-hash anchoring; verification CLI detects any modification or truncation. |

---

## 12. Workspace & Crate Layout

> **Naming Note:** Standardized on `chaski` (matching the repository name `roanbrasil/chaski`) across all crates and binaries.

| Path | Role |
| :--- | :--- |
| `crates/chaski-proto` | `.proto` schemas + generated `tonic`/`prost` types (gRPC, CloudEvents envelope, A2A v1.0 proto). |
| `crates/chaski-log` | `LogStore` trait, append-only segments, `.idx`/`.tix`, CRC32C framing, crash recovery, compaction, `redb` metadata & object store. |
| `crates/chaski-core` | Domain types, CloudEvents envelope, consumer groups, visibility timeouts, DLQ, delayed scheduler, interceptor chain. |
| `crates/chaski-schema` | `SchemaFormat` trait, JSON Schema / Avro / Protobuf validators, compatibility engine, PII metadata, Confluent REST handlers. |
| `crates/chaski-agents` | Agent registry, capability router, Task FSM, cascading cancellation, HITL approvals, versioned KV & blackboard state. |
| `crates/chaski-gateway-ai` | OpenAI-compatible HTTP gateway, `LlmProvider` trait & adapters, routing/fallback/circuit breaker, budgets, cache, guardrails. |
| `crates/chaski-gateway-a2a` | A2A v1.0 server & client gateway, Agent Card serving/verification, JWS, push notifications. |
| `crates/chaski-gateway-mcp` | MCP 2026-07-28 server & proxy gateway, `server/discover`, tool-to-capability bridge, audit emission. |
| `crates/chaski-auth` | mTLS, JWT/OIDC, Argon2 API keys, RBAC/ACL engine, namespaces, AEAD secret encryption, hash-chained audit verifier. |
| `crates/chaski-server` | Single-binary daemon assembling all subsystems, HTTP/gRPC/SSE/WS listeners, OTel/Prometheus, and embedded Web Console. |
| `crates/chaski-cli` | `chaski` CLI (`server`, `streams`, `consumers`, `schemas`, `agents`, `tasks`, `gateway`, `tail`, `replay`, `audit`). |
| `crates/chaski-client` | Ergonomic async Rust SDK built on `chaski-proto`. |
| `web/` | Embedded Web Console (React + TypeScript + Vite + Tailwind). |
| `sdks/python`, `sdks/typescript` | Generated proto clients with idiomatic async wrappers. |
| `examples/` | Runnable pattern implementations (orchestrator-worker, choreography, blackboard, contract-net, saga). |
| `deploy/` | `Dockerfile`, Helm chart, `systemd` unit, sample `chaski.toml`. |

---

## 13. Planned Dependencies & License Audit

All dependencies are audited via `cargo-deny` (`deny.toml`) and restricted to Apache-2.0 compatible licenses.

| Crate | Purpose | License |
| :--- | :--- | :--- |
| `tokio` | Async runtime | MIT |
| `tonic`, `prost`, `prost-types` | gRPC server/client & Protobuf | MIT / Apache-2.0 |
| `axum`, `tower`, `tower-http`, `hyper` | HTTP/SSE/WS, REST gateways, middleware | MIT |
| `redb` | Pure-Rust embedded ACID key-value store for metadata/cursors/state | MIT / Apache-2.0 |
| `crc32fast` | Hardware-accelerated CRC32C segment integrity | MIT / Apache-2.0 |
| `xxhash-rust` | Fast deterministic partition key hashing | BSL-1.0 / MIT (verify exact crate license via `cargo-deny`; fallback `ahash` or `blake3`) |
| `zstd` | Optional segment compression | MIT |
| `serde`, `serde_json`, `toml` | Serialization & configuration | MIT / Apache-2.0 |
| `jsonschema` | JSON Schema validation | MIT |
| `apache-avro` | Apache Avro schema parsing, validation & compatibility | Apache-2.0 |
| `prost-reflect`, `protox` | Dynamic Protobuf descriptor compilation & validation | MIT / Apache-2.0 |
| `reqwest` | Outbound HTTP client for AI/A2A/MCP gateways (`rustls` backend) | MIT / Apache-2.0 |
| `rustls`, `tokio-rustls`, `jsonwebtoken`, `argon2`, `chacha20poly1305`, `sha2` | TLS/mTLS, JWT/OIDC, key hashing, AEAD encryption, audit hash chain | Apache-2.0 / MIT |
| `tracing`, `tracing-subscriber`, `opentelemetry`, `opentelemetry-otlp`, `metrics`, `metrics-exporter-prometheus` | Structured logging, OTel distributed tracing, Prometheus metrics | MIT / Apache-2.0 |
| `clap` | CLI argument parsing | MIT / Apache-2.0 |
| `rust-embed` | Embed compiled Web Console assets into `chaski-server` binary | MIT |
| `uuid` (v7), `chrono` | Time-ordered IDs and timestamps | MIT / Apache-2.0 |
| `thiserror`, `anyhow` | Structured library errors & CLI errors | MIT / Apache-2.0 |
| `proptest`, `criterion` (dev) | Property-based testing & micro/macro benchmarks | MIT / Apache-2.0 |
| `openraft` (Phase 10) | Raft consensus for clustering | MIT / Apache-2.0 |

*(Note: Every crate added in each phase will be validated against `deny.toml` in CI before merge.)*
