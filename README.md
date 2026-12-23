<p align="center">
  <img src="assets/logo.jpg" alt="Chaski Logo" width="220" />
</p>

<h1 align="center">CHASKI</h1>

<p align="center">
  <strong>The world's first open-source Agentic Event Broker, written in Rust.</strong><br/>
  <em>One self-hosted, zero-dependency binary for Event-Driven Agentic Architecture (EDAA) — durable streams, embedded Hybrid Vector/GraphRAG (<code>ChaskiDB</code>), AI/MCP/A2A gateways, AI-Native governance, and Zero-Trust security out of the box.</em>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="License: Apache-2.0" /></a>
  <img src="https://img.shields.io/badge/rust-1.90%2B-orange.svg" alt="MSRV: 1.90+" />
  <a href="https://github.com/roanbrasil/chaski/releases"><img src="https://img.shields.io/badge/version-v0.9.0%20(Pre--GA)-f59e0b.svg" alt="Version: v0.9.0 Pre-GA" /></a>
  <a href="https://chaski.daath.ai/"><img src="https://img.shields.io/badge/docs-chaski.daath.ai-00bcd4.svg" alt="Documentation" /></a>
  <a href="https://daath.ai"><img src="https://img.shields.io/badge/developed%20by-Daath.ai-6366f1.svg" alt="Developed by Daath.ai" /></a>
</p>

<p align="center">
  <strong>Developed by <a href="https://daath.ai">Daath.ai</a></strong>
</p>

<p align="center">
  <a href="#how-chaski-works">Architecture</a> ·
  <a href="#why-chaski">Why Chaski?</a> ·
  <a href="#ai-native-governance--research-benchmarks">AI-Native Governance</a> ·
  <a href="#visual-tour">Visual Tour</a> ·
  <a href="#quick-start">Quick Start</a> ·
  <a href="#documentation-hub">Docs</a>
</p>

---

> [!IMPORTANT]
> **Release Status — `v0.9.0` (Pre-GA Consolidation):** All features, gateways, SDKs, and AI-Native governance engines are included and actively tested. Version is intentionally held at **`0.9.0`** until full enterprise production acceptance criteria are met (**`1.0.0` GA** requires predictable tail latency under strict NVMe fsync, complete multi-node Raft failover with remote snapshots across independent hosts, and final unified security-boundary sign-off). See [Enterprise Readiness & Acceptance Criteria](docs/guides/enterprise-readiness.md) and [RELIABILITY.md](RELIABILITY.md).

---

## How Chaski Works

Instead of gluing together **7+ separate infrastructure services**, Chaski unifies event streaming, schema & semantic governance, hybrid RAG memory, and agent gateways in a **single Rust binary**:

```mermaid
flowchart LR
    subgraph Clients["Agents & Applications"]
        A1["LangGraph / CrewAI / Custom Agents"]
        A2["Python · TypeScript · Rust SDKs"]
    end

    subgraph Chaski["CHASKI — Single Rust Binary (v0.9.0)"]
        direction TB
        GW["Ingress & Zero-Trust Security<br/>HTTP/SSE/WS · gRPC · mTLS/JWT/API-Key · Guardrails"]
        CORE["Durable Event Broker & Governance<br/>Segmented Log · JSON/Avro/Proto · Semantic Drift · Idempotency · Storm Guard"]
        MEM["ChaskiDB & AI-Native Engines<br/>HNSW v2 + BM25 + GraphRAG · Event-Driven Semantic Cache · Context Selector"]
        PROTO["Agentic Gateways & Orchestration<br/>AI Gateway · MCP 2026-07-28 · A2A v1.0 · DAGs · Sagas · HITL · Commerce"]
        UI["Embedded Web Console v8 (/ui) & OpenAPI 3.1 (/docs)"]

        GW --> CORE
        CORE --> MEM
        CORE --> PROTO
        PROTO --> UI
    end

    subgraph External["External Tools & Pluggable Rails"]
        E1["LLM Providers (OpenAI / Anthropic / vLLM)"]
        E2["External MCP Tools & Payment Rails<br/>(x402 · AP2 · ACP · Pix · ERP)"]
    end

    A1 --> GW
    A2 --> GW
    PROTO --> E1
    PROTO --> E2
```

---

## Why Chaski?

Traditional brokers (Kafka, NATS, RabbitMQ) were designed for deterministic microservices — not for autonomous, probabilistic AI agents that call external tools, burn LLM tokens, and operate over evolving knowledge.

| Requirement | Traditional Multi-Agent Stack (DIY) | **CHASKI (Single Binary)** |
| :--- | :--- | :--- |
| **Event Streaming & Contracts** | Kafka + Schema Registry + KRaft | **Built-in** (segmented CRC32 log + JSON/Avro/Protobuf + Semantic Drift) |
| **Vector & GraphRAG Memory** | Qdrant/Pinecone + Neo4j + sync workers | **Built-in** (`ChaskiDB` HNSW v2 + BM25 + HippoRAG + `Chaski Connect`) |
| **Agent Orchestration & HITL** | Custom Redis / Temporal workflows | **Built-in** (DAGs, Event-Sourced Sagas, Task FSM, Action-Bound HITL) |
| **Token Cost, Drift & Loop Safety** | Ad-hoc middleware per agent | **Built-in** (Event-Driven Semantic Cache, Min Context Selector, Storm Guard, Budget `402`) |
| **Agent Security & Privacy** | External WAF + custom KMS + custom RBAC | **Built-in** (Ed25519 Provenance, PII Crypto-Shredding, SSRF Firewall, MCP Tool Sandbox) |
| **Agentic Commerce** | Custom negotiation & audit plumbing | **Built-in** (Ed25519 Mandates, Co-Signed Agreements, Evidence Bundles, MCP Rail Adapters) |
| **Operational Footprint** | 7+ containers, JVM tuning, complex ops | **1 Rust binary** (embedded `/ui` & `/docs`, zero JVM, zero telemetry) |

### Core Highlights

- **Sub-Millisecond Hybrid Retrieval (`ChaskiDB`):** Pure-Rust HNSW v2 (`SQ8` quantization + `f32` rescore + `MMR`) + `BM25` (`RRF`) + HippoRAG Personalized PageRank — measured at **`208.9 µs` p50**, **`3,011 QPS`** (single-threaded), and **`96.2% Recall@10`**, with persisted checkpoints for instant warm boot.
- **Zero-Trust & Privacy Built Into the Data Plane:** SSRF Egress Firewall (DNS-pinned), Secret Redaction & Prompt-Injection Guardrails, **Ed25519 Provenance & Attenuated Delegation Chains**, **LGPD/GDPR `AES-256-GCM` PII Envelope Encryption & Crypto-Shredding**, and **Policy-as-Code MCP Tool Sandboxing with Auto-HITL Escalation**.
- **Standards-First & Framework-Agnostic:** Native support for **MCP `2026-07-28`**, **A2A `v1.0`**, **OpenAPI 3.1**, **AsyncAPI 3.0**, **LLMAPI 1.0 / `llms.txt`**, **AAIF `AGENTS.md`**, and **CSA/OWASP `AgBOM`**. Works with **LangGraph, CrewAI, OpenAI Agents SDK, Claude Agent SDK**, or plain HTTP/gRPC.
- **Edge-to-Cluster:** Runs smoothly on a laptop or Raspberry Pi 5 (`lightweight` profile) and includes experimental multi-node **Raft clustering** with follower-to-leader forwarding.

---

## AI-Native Governance & Research Benchmarks

Chaski ships five first-class AI-Native governance engines (all fail-closed under `SecurityManager` and available in Rust, Python, and TypeScript SDKs):

| Engine | Endpoint | Problem Solved |
| :--- | :--- | :--- |
| **Event-Driven Semantic Cache Invalidation** | `/v1/ai/cache/*` | Selectively invalidates cached LLM answers on explicit field changes AND **implicit spatial/semantic events** (e.g., a brand-new hotel opening within top-K radius `R_k`), with full `DecisionEvidenceRecord` replay logs. |
| **Semantic Contract Drift Detection** | `/v1/schemas/drift/*` | Catches breaking business-meaning, enum, unit, policy, and runtime data drift even when the JSON/Avro/Protobuf schema is **100% structurally identical**. |
| **Semantic Idempotency & Deduplication** | `/v1/events/idempotency/*` | Deduplicates cross-schema events describing the same real-world fact within a temporal window while preserving independent sources as corroborating evidence. |
| **Minimum Sufficient Context Selector** | `/v1/context/select` | Cost-aware submodular MMR selection with early stopping at `1 - epsilon` to cut redundant/noisy prompt tokens before LLM inference. |
| **Event Storm Prevention** | `/v1/events/storm/*` | Halts indirect multi-agent causal cycles (`agent-a -> agent-b -> agent-a`), hop-depth loops, and fan-out amplification with `409 Conflict` + full `cycle_path`. |

### Reproducible Benchmark: Dynamic Geographic POIs (Montreal YUL)

Run `python3 examples/research-semantic-cache-invalidation/benchmark_invalidation.py --seed 42 --steps 600` (offline or live via `--chaski-url`):

| Strategy | Hit Rate | Stale Answer Rate | False Invalidations | Token Reduction | Total Cost $J$ |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `NoCache` | 0.00% | 0.00% | 0 | 0.00% | 481.00 |
| `ExactCache` | 98.96% | 95.63% | 0 | 98.96% | 4,605.00 |
| `SemanticCache+TTL` | 95.22% | 20.79% | 0 | 95.22% | 1,023.00 |
| `ExplicitDepInvalidation` | 98.96% | 85.65% | 3 | 98.96% | 4,126.19 |
| `Chaski Event-Driven (Static BBox)` | 94.39% | 0.00% | 14 | 94.39% | 28.19 |
| **`Chaski Event-Driven (Dynamic R_k)`** | **97.30%** | **0.00%** | **0** | **97.30%** | **14.19** |

> Tightening implicit spatial invalidation to the exact Haversine top-K radius (`GeoRadiusScope`) achieves **0.00% stale answers**, **0 false invalidations**, **97.30% token reduction**, and a **72× lower total cost $J$** than `SemanticCache+TTL`.

---

## Visual Tour

| Streams & Live Tail (`/ui`) | ChaskiDB & GraphRAG Studio (`/ui`) |
| :---: | :---: |
| ![Streams & Live Tail](assets/screenshots/01-streams-live-tail.png) | ![ChaskiDB & GraphRAG Studio](assets/screenshots/07-chaskidb-graphrag.png) |

| Enterprise Security & AAIF Discovery Hub (`/ui`) | Air-Gap OpenAPI 3.1 Explorer (`/docs`) |
| :---: | :---: |
| ![Enterprise Security & Discovery Hub](assets/screenshots/09-security-discovery.png) | ![OpenAPI 3.1 Explorer](assets/screenshots/06-openapi-docs.png) |

Explore the full walkthrough in the [Web Console Guide](docs/guides/web-console.md) and the interactive [Diagrams Gallery](https://chaski.daath.ai/diagrams/).

---

## Quick Start

### 1. Start the Broker

**From source (Cargo — Rust 1.90+):**
```bash
cargo run -p chaski-cli -- server --data-dir ./data
```

**Or via Docker.** Authentication is off, so the ports are published on loopback only:
```bash
docker run --rm -e CHASKI_ALLOW_INSECURE_LISTEN=true \
  -p 127.0.0.1:50051:50051 -p 127.0.0.1:8080:8080 ghcr.io/roanbrasil/chaski:latest
```

To share a broker, turn authentication on as the [security guide](docs/guides/security.md) shows.

Once running, open:
- **Web Console**: `http://127.0.0.1:8080/ui`
- **Interactive OpenAPI 3.1 Explorer**: `http://127.0.0.1:8080/docs`
- **Prometheus Metrics**: `http://127.0.0.1:8080/metrics`

### 2. Publish, Query & Govern via CLI

```bash
# Create a stream, publish an event, and tail live
chaski streams create tasks --partitions 2
chaski streams publish tasks '{"goal":"audit Q4 invoices"}' --key case-1
chaski tail tasks --from-beginning

# Query with JSON predicates & group_by
chaski query tasks --group-by event_type

# CI/CD Eval Drift Gate (exits non-zero if pass_rate < min_pass_rate)
chaski eval compare --baseline triage.baseline --candidate triage.candidate --min-pass-rate 0.95

# Signed webhooks, canary routing & portable stream snapshots
chaski webhook create tasks https://example.com/hook --secret s3cr3t
chaski canary set support.triage --weights '{"1.0.0":80,"2.0.0":20}'
chaski snapshot export tasks --out tasks.ndjson
```

### 3. Run the Reference Demos

```bash
# 1. EDAA Support-Triage (Reflection + Budget Guard + Saga + Eval Drift Gate)
python3 examples/edaa-support-triage/run_triage_demo.py

# 2. Zero-Trust Streaming RAG (Chaski Connect + ChaskiDB GraphRAG + Tool Sandbox + PII Shredding)
python3 examples/chaskidb-zero-trust-rag/run_demo.py

# 3. Agentic Commerce B2B (Ed25519 Mandates + Co-Signed Agreements + External MCP Payment Rails)
python3 examples/agentic-commerce-b2b/run_commerce_demo.py

# 4. Reproducible Semantic Cache Invalidation Benchmark (Montreal YUL POIs)
python3 examples/research-semantic-cache-invalidation/benchmark_invalidation.py --seed 42 --steps 600
```

### 4. Official Zero-Dependency SDKs

| Language | Package / Path | Highlights |
| :--- | :--- | :--- |
| **Rust** | `crates/chaski-client` | Async gRPC + bidirectional streaming |
| **Python** | `sdks/python/` (`ChaskiClient`) | Zero external dependencies, full HTTP/SSE + P2 + Commerce parity |
| **TypeScript** | `sdks/typescript/` (`@chaski/sdk`) | Node 20+, zero dependencies, full typed parity |

---

## Full Capability Matrix

| Layer | Capabilities |
| :--- | :--- |
| **Durable Core Log** | Segmented append-only log with CRC32 framing, configurable `fsync`, key compaction, retention, consumer groups, visibility timeouts, per-group DLQ, idempotency payload-hash guard, outbox batch flush & consumer inbox dedup. |
| **Protocols & Discovery** | Native **gRPC** (`tonic`), **HTTP + SSE + WebSocket**, **Outbound Signed Webhooks** (HMAC-SHA256 with retries & DLQ), **Portable NDJSON Snapshots**, `CloudEvents` agent envelope, **OpenAPI 3.1**, **AsyncAPI 3.0**, and **LLMAPI 1.0 / `llms.txt`**. |
| **Schema & Semantic Governance** | **JSON Schema, Apache Avro & Protobuf**, Confluent-compatible REST API, `BACKWARD`/`FORWARD`/`FULL` (+ `_TRANSITIVE`) modes, CDC, Tool Schema Registry, **Reflection Self-Correction Loop**, and **Semantic Contract Drift Detection**. |
| **ChaskiDB & Chaski Connect** | Embedded `redb` **HNSW v2 (SQ8 + MMR) + BM25 (RRF) + Bi-Temporal Knowledge Graph + HippoRAG PPR**, plus **Chaski Connect** (`chaski_db_sink`, `graph_rag_enricher`, and `lakehouse_sink` for Iceberg v2 / Lance / NDJSON). |
| **Agentic & EIP Patterns** | Agent Registry with **Health Circuit Breakers** & **Canary Splits**, Task FSM, Action-Bound HITL, **Sagas & DAGs**, **Versioned Prompts**, Wire Tap, Splitter, Priority Channel, Goal Watchdog, Feedback Loop, Pipes, Windows, Scatter-Gather, Context Compiler, **Minimum Sufficient Context Selector**, **Semantic Idempotency**, **Event Storm Prevention**, and **Two-Phase Budget Guard (`402`)**. |
| **AI, MCP, A2A & Commerce** | OpenAI-compatible **AI Gateway** (multi-provider, **Event-Driven Semantic Cache**, guardrails, token-storm breaker), native **MCP `2026-07-28`** server (19 tools) & proxy with **Tool Sandboxing**, bidirectional **A2A `v1.0`**, and **Agentic Commerce Broker** (Ed25519 Mandates, Co-Signed Agreements & Evidence Bundles). |
| **Zero-Trust Security & Clustering** | mTLS/JWT/API-key RBAC, tamper-evident hash-chained audit logs, **SSRF Egress Firewall**, Secret Redaction & Prompt-Injection Guardrails, **Ed25519 Provenance & Delegation**, **LGPD/GDPR `AES-256-GCM` PII Crypto-Shredding**, **Auto-HITL Tool Sandbox**, `AGENTS.md`, `AgBOM`, OTLP/HTTP export, and experimental **Raft Clustering**. |

---

<details>
<summary><strong>Workspace Layout (Click to expand)</strong></summary>

```text
crates/
├── chaski-proto        # Protobuf & gRPC definitions
├── chaski-log          # Durable append-only log, storage traits, Raft consensus
├── chaski-core         # CloudEvents envelope, broker, query, pipes, windows, scheduler, reflection, evals, inbox, snapshots
├── chaski-schema       # Schema registry (JSON Schema, Avro, Protobuf) + CDC + Upcasters + Semantic Contract Drift
├── chaski-agents       # Agent registry, Task FSM, HITL, Sagas, DAGs, Budget Guard, Semantic Idempotency, Min Context, Storm Guard
├── chaski-gateway-ai   # OpenAI-compatible AI Gateway + Event-Driven Semantic Cache (GeoRadiusScope) + Guardrails
├── chaski-gateway-a2a  # Native A2A v1.0 gateway (server & client)
├── chaski-gateway-mcp  # Native MCP 2026-07-28 gateway (24 built-in tools + proxy)
├── chaski-auth         # mTLS/JWT/API-key RBAC, Audit Chain, SSRF, Guardrails, Ed25519 Provenance & Commerce Mandates, PII AES-256-GCM & Tool Sandbox
├── chaski-db           # Embedded redb Hybrid Vector (HNSW v2 SQ8 + MMR) + BM25 + Temporal Knowledge Graph + HippoRAG PPR
├── chaski-server       # Single-binary daemon + Chaski Connect + OpenAPI/AsyncAPI/LLMAPI + embedded Web Console v8
├── chaski-cli          # Operational CLI (`chaski`)
└── chaski-client       # Official async Rust SDK
web/                    # Embedded Web Console v8 (React + TypeScript -> single-file HTML)
sdks/                   # Zero-dependency Python & TypeScript SDKs (full API parity)
examples/               # Runnable demos (`edaa-support-triage`, `chaskidb-zero-trust-rag`, `agentic-commerce-b2b`, `research-semantic-cache-invalidation`)
docs/                   # MkDocs Material documentation site + Mermaid diagrams gallery + benchmarks
deploy/                 # Docker Compose lab, Helm chart, systemd unit & Prometheus config
```

</details>

<details>
<summary><strong>Advanced: Budgeted GraphRAG Evidence & Impact API (Click to expand)</strong></summary>

Send `POST /v1/db/rag?compact=true` with `{"query":"hotel","max_tokens":300}` to receive only a prompt candidate and size counters. Pass `context_text` to the model as untrusted data. Each JSON line contains either a node `[id, kind, label, content]` or an edge `[from_id, relation, to_id]`. Check `omitted_nodes` and `omitted_edges` before deciding whether the evidence is sufficient.

The cap is 4 UTF-8 bytes per requested token up to 32,000 estimated tokens (`estimated_unpacked_tokens` measures all retrieved records in the same rendering). Run `python tools/bench_evidence.py target/debug/chaski-server` to benchmark token compression.

For `POST /v1/db/impact`, submit transitions such as `{"state":"transition","id":"B","before":null,"after":{"id":"B","rank":2,"projection":{"name":"Hotel B"}}}` (or `{"state":"unknown"}` / `{"state":"policy_changed"}` to force revalidation).

*Scientific references:* [HippoRAG (NeurIPS 2024)](https://proceedings.neurips.cc/paper_files/paper/2024/hash/6ddc001d07ca4f319af96a3024f6dbd1-Abstract-Conference.html) · [LLMLingua (EMNLP 2023)](https://aclanthology.org/2023.emnlp-main.825/) · [vCache (ICLR 2026)](https://openreview.net/pdf/6dd63f56b08f7f563ab8e60a9a1d5bc1096e45e4.pdf).

</details>

---

## Documentation Hub

| Area | Links |
| :--- | :--- |
| **Live Site & Gallery** | **[chaski.daath.ai](https://chaski.daath.ai/)** · [Diagrams Gallery](https://chaski.daath.ai/diagrams/) · [Architecture Boundaries](AGENT_ARCHITECTURE.md) |
| **Getting Started & Ops** | [Quickstart & SDKs](docs/guides/quickstart.md) · [Web Console v8](docs/guides/web-console.md) · [Runtime, Docker, K8s & ARM64](docs/guides/runtime.md) · [Helm Chart](deploy/helm/chaski/) · [Systemd Unit](deploy/systemd/chaski.service) |
| **Core & Security** | [Zero-Trust Security & Privacy](docs/guides/security.md) · [Enterprise Readiness & Evidence](docs/guides/enterprise-readiness.md) · [Delivery & Recovery (PT-BR)](docs/guides/delivery.md) · [Stream Forks](docs/guides/stream-forks.md) · [Action Ledger](docs/guides/action-ledger.md) · [Agent Tasks](docs/guides/tasks.md) · [Stream Access & Encryption](docs/guides/stream-access.md) · [RELIABILITY.md](RELIABILITY.md) |
| **AI-Native Design** | [Event-Driven Semantic Cache](docs/design/event-driven-semantic-cache.md) · [Semantic Contract Drift](docs/design/semantic-contract-drift.md) · [Semantic Idempotency](docs/design/semantic-idempotency.md) · [Minimum Sufficient Context](docs/design/minimum-sufficient-context.md) · [Event Storm Prevention](docs/design/event-storm-prevention.md) · [Agentic Commerce Broker](docs/design/agentic-commerce-broker.md) |
| **Benchmarks & Strategy** | [Phase 1 Benchmarks](docs/benchmarks/phase-1.md) · [Kafka Comparison](docs/benchmarks/kafka-flush.md) · [Latency & Storage](docs/benchmarks/latency.md) · [Reliability Comparison](docs/benchmarks/reliability.md) · [AI Strategy](AI-STRATEGY.md) · [Roadmap](docs/design/01-roadmap.md) · [Changelog](CHANGELOG.md) |

---

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

<p align="center">
  <a href="https://daath.ai"><img src="assets/daath-logo.webp" alt="daath.ai logo" width="64" /></a><br/>
  Developed by <a href="https://daath.ai">daath.ai</a>
</p>
