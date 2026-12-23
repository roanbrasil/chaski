<p align="center">
  <img src="assets/logo.jpg" alt="Chaski Logo" width="240" />
</p>

<h1 align="center">CHASKI</h1>

<p align="center">
  <strong>The world's first open-source Agentic Event Broker, written in Rust.</strong><br/>
  <em>One self-hosted, zero-dependency binary for Event-Driven Agentic Architecture (EDAA) — durable streams, embedded Hybrid Vector/GraphRAG (<code>ChaskiDB</code>), MCP &amp; A2A gateways, and Zero-Trust governance out of the box.</em>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="License: Apache-2.0" /></a>
  <img src="https://img.shields.io/badge/rust-1.90%2B-orange.svg" alt="MSRV: 1.90+" />
  <a href="https://github.com/roanbrasil/chaski/releases"><img src="https://img.shields.io/badge/release-v1.3.0-green.svg" alt="Release: v1.3.0" /></a>
  <a href="https://chaski.daath.ai/"><img src="https://img.shields.io/badge/docs-chaski.daath.ai-00bcd4.svg" alt="Documentation" /></a>
</p>

---

[Architecture diagrams and integration boundaries](AGENT_ARCHITECTURE.md) · [Live Docs & Diagrams Gallery](https://chaski.daath.ai/)

[Security, production acceptance criteria and research evidence](docs/guides/enterprise-readiness.md)

## Why Chaski?

Traditional message brokers (Kafka, NATS, RabbitMQ) were built for deterministic microservices — not for autonomous, probabilistic AI agents. Building production multi-agent systems usually forces teams to stitch together **7+ separate services**: a broker, a schema registry, a vector database, a knowledge graph, a semantic cache, an MCP proxy, and custom guardrails.

**CHASKI is the world's first Agentic Event Broker** — unifying the entire multi-agent runtime substrate into **one self-hosted, air-gap-ready Rust binary** with zero JVM, zero external dependencies, and zero telemetry.

### Key Advantages

- **1 Binary Instead of 7+ Services:** Durable partitioned log, Schema Registry (JSON/Avro/Protobuf), `ChaskiDB` (Hybrid Vector + BM25 + Temporal Knowledge Graph), `Chaski Connect` (Streaming RAG & Iceberg/Lance), AI/MCP/A2A Gateways, Zero-Trust security, and an embedded Web Console — all in a single executable.
- **Native Agentic Primitives (Not Bolted-On Glue):** First-class DAGs, Event-Sourced Sagas with LIFO compensation, Versioned Prompt Registry, Action-Bound HITL approvals, Two-Phase Budget Guard (`402`), Reflection Self-Correction Loops, Eval Drift Gates, Goal Watchdogs, and Feedback Loops.
- **Embedded `ChaskiDB` with Sub-Millisecond Retrieval:** Pure-Rust HNSW v2 (`SQ8` quantization + `f32` rescore + `MMR`) + `BM25` (`RRF`) + HippoRAG Personalized PageRank — measured at **`208.9 µs` p50**, **`3,011 QPS`** (single-threaded), and **`96.2% Recall@10`**, with persisted HNSW checkpoints for instant warm boot.
- **Zero-Trust & Compliance Built Into the Data Plane:** SSRF Egress Firewall, Data-Plane Secret Redaction & Prompt-Injection Guardrails, **Ed25519 Event Provenance & Attenuated Delegation Chains** (Confused Deputy prevention), **LGPD/GDPR PII `AES-256-GCM` Envelope Encryption & Crypto-Shredding**, and **Policy-as-Code MCP Tool Sandboxing with Auto-HITL Escalation**.
- **Framework-Agnostic & Standards-First:** Works seamlessly with **LangGraph, CrewAI, OpenAI Agents SDK, Claude Agent SDK**, or custom agents over **MCP `2026-07-28`**, **A2A `v1.0`**, **OpenAPI 3.1**, **AsyncAPI 3.0**, **LLMAPI 1.0 / `llms.txt`**, **AAIF `AGENTS.md`**, and **CSA/OWASP `AgBOM`**.
- **Edge Ready:** Runs comfortably on a laptop or Raspberry Pi 5 (`lightweight` profile). Raft clustering is **experimental**: the standard binary starts one standalone broker.

### Chaski vs. Traditional Multi-Agent Stack

| Requirement | Traditional Stack (DIY) | **CHASKI (Single Binary)** |
| :--- | :--- | :--- |
| **Event Streaming & Contracts** | Kafka + Schema Registry + ZooKeeper/KRaft | **Built-in** (segmented log + JSON/Avro/Protobuf) |
| **Vector & GraphRAG Memory** | Qdrant/Pinecone + Neo4j + sync workers | **Built-in** (`ChaskiDB` + `Chaski Connect` Streaming RAG) |
| **Agent Orchestration & HITL** | Custom Redis/Temporal workflows | **Built-in** (DAGs, Sagas, Task FSM, Action-Bound HITL) |
| **Cost, Drift & Loop Safety** | Ad-hoc middleware per agent | **Built-in** (Budget Guard `402`, Eval Drift Gate, Reflection) |
| **Agent Security & Privacy** | External WAF + custom KMS + custom RBAC | **Built-in** (Ed25519, PII Crypto-Shredding, Tool Sandbox) |
| **Operational Footprint** | 7+ containers, JVM heap tuning, complex ops | **1 Rust binary** (embedded `/ui` & `/docs`, zero telemetry) |

---

## Full Capability Matrix

| Layer | Capabilities |
|---|---|
| **Durable Core Log** | Segmented append-only log with CRC32 framing, configurable `fsync`, key compaction, retention, consumer groups, visibility timeouts, per-group DLQ, idempotency payload-hash guard, **[stream forks with promotion](docs/guides/stream-forks.md)**, **[action ledger for uncertain outcomes](docs/guides/action-ledger.md)**, outbox batch flush & consumer inbox dedup. |
| **Protocols & APIs** | Native **gRPC** (`tonic` bidirectional streaming), **HTTP + SSE + WebSocket**, **Outbound Signed Webhooks** (HMAC-SHA256 `X-Chaski-Signature-256` with retries & DLQ), **Portable NDJSON Stream Snapshots & Restore**, `CloudEvents` agent envelope, **OpenAPI 3.1** (`/openapi.json` & `/docs`), **AsyncAPI 3.0** (`/asyncapi.json` & `/v1/asyncapi/import`), and **LLMAPI 1.0 + `llms.txt`** (`/llmapi.json`, `/llms.txt`, `/llms-full.txt`). |
| **Schema Registry & Governance** | **JSON Schema, Apache Avro & Protobuf** behind one `SchemaFormat` trait, Confluent-compatible REST API, compatibility modes (`BACKWARD`/`FORWARD`/`FULL` + `_TRANSITIVE`), PII markers, Consumer-Driven Contracts (CDC), Tool Schema Registry, and **Schema-Guided Self-Correction / Reflection Loop** (`chaski.schema.repair_requested`). |
| **ChaskiDB & Chaski Connect** | Embedded `redb` **Hybrid Vector (pure-Rust HNSW v2 + SQ8 quantization + MMR) + BM25 (RRF) + Bi-Temporal Knowledge Graph + HippoRAG Personalized PageRank** (`/v1/db/*`, `/v1/db/metrics`), plus **Chaski Connect** (`chaski_db_sink` Streaming RAG, `graph_rag_enricher` Stream-Graph Join, and `lakehouse_sink` for Apache Iceberg v2 / Lance / NDJSON). |
| **Agentic & EIP Patterns** | Agent Registry with **Health Circuit Breakers**, **Weighted Canary / A/B Version Splitting** & semantic routing, A2A-aligned Task FSM, Action-Bound HITL approvals, **Event-Sourced Sagas & DAG Workflows**, **Versioned Prompt Registry**, **EIP Wire Tap, Message Splitter & Priority Channel (anti-starvation aging)**, **Goal Watchdog** (`_sys.goals`), **Feedback Loop** (`_sys.feedback` -> `ChaskiDB`), **AI Reasoning Policy Enforcement** (`CoT`/`ToT`/`provider_effort`), Pipes, Windows, Scatter-Gather, Reflection Guard, Context Compiler, and Two-Phase Budget Guard (`402`). |
| **Built-in AI, MCP & A2A Gateways** | OpenAI-compatible **AI Gateway** (multi-provider, semantic cache, guardrails, token-storm circuit breaker), native **MCP `2026-07-28`** server (24 built-in tools) & proxy with **Policy-as-Code Tool Sandboxing**, and bidirectional **A2A `v1.0`** gateway. |
| **Zero-Trust Security, Privacy & Governance** | mTLS/JWT/API-key RBAC, tamper-evident hash-chained audit logs, **SSRF Egress Firewall**, **Data-Plane Secret Redaction & Prompt-Injection Guardrails**, **Ed25519 Event Provenance & Attenuated Delegation Chains (Confused Deputy Prevention)**, **PII Field-Level `AES-256-GCM` Envelope Encryption & Crypto-Shredding (LGPD/GDPR)**, **Tool Sandboxing & Auto-HITL Escalation**, **AAIF `AGENTS.md`** (`/AGENTS.md`), **CSA/OWASP `AgBOM`** (`/agbom.json`), OTLP/HTTP export, Eval Drift Gate, and **Raft Clustering**. |
| **Embedded Web Console v8** | Full React + TypeScript control plane compiled into a single HTML bundle served directly at `/ui` — live stream tail, `ChaskiDB` GraphRAG Studio (SVG subgraph visualizer), DAGs/Prompts/Connect, Security & Discovery Hub (SSRF, Guardrails, Provenance, Crypto-Shredding, Tool Sandbox), schemas, agents, tasks, HITL, evals & budgets, webhooks, canary splits & snapshots. |

---

See the [delivery and recovery guide (PT-BR)](docs/guides/delivery.md) for retention, compaction, group offsets, local durability and crash tests. Review existing cleanup policies before upgrading.

## Visual Tour (Embedded Web Console v8 & OpenAPI 3.1)

| Streams & Live Tail (`/ui`) | ChaskiDB & GraphRAG Studio (`/ui`) |
|---|---|
| ![Streams & Live Tail](assets/screenshots/01-streams-live-tail.png) | ![ChaskiDB & GraphRAG Studio](assets/screenshots/07-chaskidb-graphrag.png) |

| Enterprise Security & AAIF Discovery Hub (`/ui`) | Air-Gap OpenAPI 3.1 Explorer (`/docs`) |
|---|---|
| ![Enterprise Security & Discovery Hub](assets/screenshots/09-security-discovery.png) | ![OpenAPI 3.1 Explorer](assets/screenshots/06-openapi-docs.png) |

See the complete visual walkthrough in [Web Console Guide](docs/guides/web-console.md) and the interactive [Diagrams Gallery](https://chaski.daath.ai/diagrams/).

---

## Quick Start

### Option 1: Docker (GHCR)

Try it on your own machine. Authentication is off, so the ports are published on loopback only:

```bash
docker run --rm -e CHASKI_ALLOW_INSECURE_LISTEN=true \
  -p 127.0.0.1:50051:50051 -p 127.0.0.1:8080:8080 ghcr.io/roanbrasil/chaski:v1.3.0
```

To share a broker, turn authentication on. `docker compose up` reads both secrets from the environment:

```bash
export CHASKI_STREAM_ADMIN_TOKEN="$(openssl rand -hex 32)"
export CHASKI_MASTER_KEK_B64="$(openssl rand -base64 32)"
docker compose up --build chaski
```

Keep both values in a secret manager. The broker cannot open encrypted data without the master key. See the [security guide](docs/guides/security.md) for keys, roles and network rules.

Open:
- **Web Console**: `http://127.0.0.1:8080/ui`
- **Interactive OpenAPI 3.1 Explorer**: `http://127.0.0.1:8080/docs`
- **Prometheus Metrics**: `http://127.0.0.1:8080/metrics`

### Option 2: Prebuilt Binary or Cargo

Download a prebuilt Linux (`x86_64`) or macOS (`aarch64`) archive + `.sha256` from [GitHub Releases](https://github.com/roanbrasil/chaski/releases), or build from source:

```bash
cargo run -p chaski-cli -- server --data-dir ./data
```

In another terminal:

```bash
# Streams & live tail
chaski streams create tasks --partitions 2
chaski streams publish tasks '{"goal":"audit Q4 invoices"}' --key case-1
chaski tail tasks --from-beginning

# Query with JSON predicates & group_by
chaski query tasks --group-by event_type

# CI/CD Eval Drift Gate (exits non-zero if pass_rate < min_pass_rate)
chaski eval compare --baseline triage.baseline --candidate triage.candidate --min-pass-rate 0.95

# Outbound signed webhooks, weighted canary routing & portable stream snapshots
chaski webhook create tasks https://example.com/hook --secret s3cr3t
chaski canary set support.triage --weights '{"1.0.0":80,"2.0.0":20}'
chaski snapshot export tasks --out tasks.ndjson
```

### Option 3: Run the Reference Demos

```bash
# EDAA Support-Triage (Reflection + Budget Guard + Saga + Eval Drift Gate)
python3 examples/edaa-support-triage/run_triage_demo.py

# Zero-Trust Streaming RAG (Chaski Connect + ChaskiDB GraphRAG + Tool Sandbox Auto-HITL + PII Crypto-Shredding)
python3 examples/chaskidb-zero-trust-rag/run_demo.py
```

### Option 4 — Three-node Raft component test

```bash
cargo test --locked -p chaski-server --test cluster_multinode_e2e
```

The test writes directly through the Raft log. Regular REST and gRPC publication uses local storage. See the [EDAA review and failover acceptance criteria](docs/design/edaa-review.md) before planning a distributed deployment.
See the [latency and storage benchmarks](docs/benchmarks/latency.md) for disk, concurrency, encryption and compression measurements.
See the [semantic cache, ranked impact and routing preview guide](docs/guides/semantic-engine.md) for runnable examples.

See also [Helm Chart](deploy/helm/chaski/) and [Hardened Systemd Unit](deploy/systemd/chaski.service).

---

## SDKs

- **Rust**: `crates/chaski-client` (async gRPC + streaming)
- **Python (zero dependencies)**: `sdks/python/` (`ChaskiClient`)
- **TypeScript / Node 20+ (zero dependencies)**: `sdks/typescript/` (`@chaski/sdk`)

---

## Workspace Layout

```text
crates/
├── chaski-proto        # Protobuf & gRPC definitions
├── chaski-log          # Durable append-only log, storage traits, Raft consensus
├── chaski-core         # CloudEvents envelope, broker, query, pipes, windows, scheduler, reflection, evals, inbox, snapshots
├── chaski-schema       # Schema registry (JSON Schema, Avro, Protobuf) + CDC + Upcasters
├── chaski-agents       # Agent registry + circuit breakers + canary splits, Task FSM, HITL, Vector Memory, Sagas, Gathers, Budget Guard
├── chaski-gateway-ai   # Built-in OpenAI-compatible AI Gateway + Semantic Cache + Guardrails
├── chaski-gateway-a2a  # Native A2A v1.0 gateway (server & client)
├── chaski-gateway-mcp  # Native MCP 2026-07-28 gateway (24 built-in tools + proxy)
├── chaski-auth         # mTLS/JWT/API-key RBAC, Audit Chain, SSRF, Guardrails, Ed25519 Provenance, PII AES-256-GCM & Tool Sandbox
├── chaski-db           # Embedded redb Hybrid Vector (HNSW v2 SQ8 + MMR) + BM25 + Temporal Knowledge Graph + HippoRAG PPR
├── chaski-server       # Single-binary daemon + Chaski Connect + OpenAPI/AsyncAPI/LLMAPI + embedded Web Console v8
├── chaski-cli          # Operational CLI (`chaski`)
└── chaski-client       # Official async Rust SDK
web/                    # Embedded Web Console v8 (React + TypeScript -> single-file HTML)
sdks/                   # Zero-dependency Python & TypeScript SDKs (full API parity)
examples/               # Runnable reference demos (`edaa-support-triage`, `chaskidb-zero-trust-rag`, `patterns/`)
docs/                   # MkDocs Material documentation site + Mermaid diagrams gallery + benchmarks
deploy/                 # Docker Compose lab, Helm chart, systemd unit & Prometheus config
```

## Documentation

- [Lightweight, Docker, Kubernetes, ARM64 e benchmark](docs/guides/runtime.md)

- [Exemplos por menu, avaliação e custos](docs/guides/samples.md) · [Permissões e criptografia](docs/guides/stream-access.md) · [Governança](docs/guides/schema-governance.md)

- **[Live Documentation Site & Diagrams Gallery (GitHub Pages)](https://chaski.daath.ai/)**
- [Quickstart & SDKs](docs/guides/quickstart.md) · [Stream Forks](docs/guides/stream-forks.md) · [Action Ledger](docs/guides/action-ledger.md) · [ChaskiDB & Chaski Connect](docs/guides/chaskidb.md) · [Agentic & EIP Patterns](docs/guides/agentic-patterns.md) · [Zero-Trust Security & Privacy](docs/guides/security.md)
- [Embedded Web Console & API Explorer Guide](docs/guides/web-console.md)
- [Architecture & System Design](docs/design/00-architecture.md) · [Roadmap](docs/design/01-roadmap.md) · [Phase 1 Benchmarks](docs/benchmarks/phase-1.md) · [Changelog](CHANGELOG.md)

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

[Operational changes, verification and limitations](RELIABILITY.md)

[AI priorities and evaluation criteria](AI-STRATEGY.md)

### Budgeted GraphRAG evidence

Send `POST /v1/db/rag?compact=true` with `{"query":"hotel","max_tokens":300}` to receive only a prompt candidate and size counters. The default response remains available for debugging. Pass only `context_text` to the model as untrusted data. Each JSON line contains either a node `[id, kind, label, content]` or an edge `[from_id, relation, to_id]`. Whole records are considered in retrieval order, skipping oversized records and relationships with missing endpoints. Check `omitted_nodes` and `omitted_edges` before deciding whether the evidence is sufficient. An empty result may mean insufficient space.

The cap is four UTF-8 bytes per requested token up to 32,000 estimated tokens. `estimated_unpacked_tokens` measures all retrieved records in the same rendering. Neither count measures billed usage. Recheck the final prompt with your model tokenizer. This output filter still performs normal retrieval and the server trace measures the original context. Run `python tools/bench_evidence.py target/debug/chaski-server` after building the server and installing optional Python package `tiktoken`. Compare both context fields separately from the full debugging response.

[HippoRAG (NeurIPS 2024)](https://proceedings.neurips.cc/paper_files/paper/2024/hash/6ddc001d07ca4f319af96a3024f6dbd1-Abstract-Conference.html) motivates graph retrieval. [LLMLingua (EMNLP 2023)](https://aclanthology.org/2023.emnlp-main.825/) studies prompt compression. This mode uses whole-record selection without a model. [vCache (ICLR 2026)](https://openreview.net/pdf/6dd63f56b08f7f563ab8e60a9a1d5bc1096e45e4.pdf) studies response reuse with error control. A cache hit can avoid generation, but matching a previous question alone cannot establish freshness after a knowledge revision or permission change.

For `POST /v1/db/impact`, a query owner can submit a change such as
`{"state":"transition","id":"B","before":null,"after":{"id":"B","rank":2,"projection":{"name":"Hotel B"}}}`.
Use null only for known ineligible or absent rows. Send `{"state":"unknown"}` for missing evidence and `{"state":"policy_changed"}` when eligibility or ranking rules change. Both require revalidation. A contradictory before-image or a stale previous revision also forces revalidation. The caller computes eligibility and ranks, applies the returned invalidation, and advances the revision atomically.

---

<p align="center">
  <a href="https://daath.ai"><img src="assets/daath-logo.webp" alt="daath.ai logo" width="64" /></a><br/>
  Developed by <a href="https://daath.ai">daath.ai</a>
</p>
