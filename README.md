<p align="center">
  <img src="assets/logo.jpg" alt="Chaski Logo" width="240" />
</p>

<h1 align="center">CHASKI</h1>

<p align="center">
  <strong>An open-source event broker built for AI agents, written in Rust.</strong><br/>
  <em>One self-hosted binary for Event-Driven Agentic Architecture (EDAA).</em>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="License: Apache-2.0" /></a>
  <img src="https://img.shields.io/badge/rust-1.90%2B-orange.svg" alt="MSRV: 1.90+" />
  <a href="https://github.com/roanbrasil/chaski/releases"><img src="https://img.shields.io/badge/release-v1.3.0-green.svg" alt="Release: v1.3.0" /></a>
</p>

---

## Why Chaski?

Agents are easy to write. The hard part of a multi-agent system is the **substrate between them**: durable logs, contract enforcement, deduplication, cost protection, human-in-the-loop approvals, saga compensation, and replayable evaluations.

**Chaski** ships all of that in **one self-hosted, air-gap-ready Rust binary** with zero telemetry:

| Layer | Capabilities |
|---|---|
| **Durable Core Log** | Segmented append-only log with CRC32 framing, configurable `fsync`, key compaction, retention, consumer groups, visibility timeouts, per-group DLQ, idempotency payload-hash guard, outbox batch flush & consumer inbox dedup. |
| **Protocols & APIs** | Native **gRPC** (`tonic` bidirectional streaming), **HTTP + SSE + WebSocket**, **Outbound Signed Webhooks** (HMAC-SHA256 `X-Chaski-Signature-256` with retries & DLQ), **Portable NDJSON Stream Snapshots & Restore**, `CloudEvents` agent envelope, **OpenAPI 3.1** (`/openapi.json` & `/docs`), **AsyncAPI 3.0** (`/asyncapi.json` & `/v1/asyncapi/import`), and **LLMAPI 1.0 + `llms.txt`** (`/llmapi.json`, `/llms.txt`, `/llms-full.txt`). |
| **Schema Registry & Governance** | **JSON Schema, Apache Avro & Protobuf** behind one `SchemaFormat` trait, Confluent-compatible REST API, compatibility modes (`BACKWARD`/`FORWARD`/`FULL` + `_TRANSITIVE`), PII markers, Consumer-Driven Contracts (CDC), Tool Schema Registry, and **Schema-Guided Self-Correction / Reflection Loop** (`chaski.schema.repair_requested`). |
| **Agentic Runtime Patterns** | Agent Registry with **Health Circuit Breakers**, **Weighted Canary / A/B Version Splitting** & semantic routing, A2A-aligned Task FSM, Action-Bound HITL approvals, **Event-Sourced Saga Orchestrator** (`_sys.sagas` + LIFO compensation), **Event-Driven DAG Workflow Orchestrator** (`_sys.dags` + parallel fan-out/fan-in + cycle detection), **Versioned Agent Prompt Registry** (`_sys.prompts` + aliases + SHA-256 pinning), **Declarative Event Pipes**, **Event Coalescing / Debounce Windows**, **Scatter-Gather Fan-In Barriers**, **Recurring Cron Scheduler** (`_sys.timers`), **Vector Memory Store** (`_sys.memory`), **Token-Budgeted Context Compiler**, and **Two-Phase Budget Reservation & Settlement Guard** (`_sys.budgets`). |
| **Built-in AI, MCP & A2A Gateways** | OpenAI-compatible **AI Gateway** (multi-provider, semantic cache, prompt-injection & PII guardrails, token-storm circuit breaker), native **MCP `2026-07-28`** server (19 built-in tools) & proxy, and bidirectional **A2A `v1.0`** gateway. |
| **Observability, Evals & Security** | Causation DAG reconstruction, orphan detector, **OTLP/HTTP** trace export, NDJSON audit export, **Baseline vs Candidate Eval Drift Gate** (`_sys.evals` + CI exit codes), mTLS/JWT/API-key RBAC, multi-tenant namespaces, tamper-evident hash-chained audit logs, **SSRF & Egress Firewall**, **Data-Plane Secret Redaction & Indirect Prompt-Injection Guardrails**, and **Raft Clustering**. |
| **Embedded Web Console v7** | Full React + TypeScript control plane compiled into a single HTML bundle served directly at `/ui` — live stream tail, schemas, agents, tasks, HITL, AI gateway, causation DAG, schedules, memory & query, pipes & sagas, windows/gathers/context/reflection, evals & budgets, outbound webhooks, canary splits & stream snapshots. |

---

## Visual Tour (Embedded Web Console v7 & OpenAPI 3.1)

| Streams & Live Tail (`/ui`) | Eval Drift Gate & Budget Guard (`/ui`) |
|---|---|
| ![Streams & Live Tail](assets/screenshots/01-streams-live-tail.png) | ![Eval Drift Gate & Budgets](assets/screenshots/04-evals-budgets.png) |

| Outbound Webhooks, Canary Splits & Snapshots (`/ui`) | Air-Gap OpenAPI 3.1 Explorer (`/docs`) |
|---|---|
| ![Webhooks & Canary](assets/screenshots/05-webhooks-canary.png) | ![OpenAPI 3.1 Explorer](assets/screenshots/06-openapi-docs.png) |

See the complete visual walkthrough in [Web Console v7 Guide](docs/guides/web-console.md).

---

## Quick Start

### Option 1: Docker (GHCR)

```bash
docker run --rm -p 50051:50051 -p 8080:8080 ghcr.io/roanbrasil/chaski:v1.3.0
```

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

### Option 3: Run the EDAA Support-Triage Reference Demo

```bash
python3 examples/edaa-support-triage/run_triage_demo.py
```

Exercises Schema Reflection Loop, Two-Phase Budget Reservation (`402` fan-out guard), Event-Sourced Saga with LIFO reverse compensation, and Baseline vs Candidate Eval Drift Gate end-to-end.

### Option 4: 3-Node Raft Cluster

```bash
docker compose -f deploy/docker-compose.cluster.yml up -d
```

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
├── chaski-gateway-mcp  # Native MCP 2026-07-28 gateway (19 built-in tools + proxy)
├── chaski-auth         # mTLS, JWT/OIDC, API keys, RBAC, namespaces & tamper-evident audit
├── chaski-server       # Single-binary daemon + outbound webhooks + OpenAPI 3.1 + embedded Web Console v7
├── chaski-cli          # Operational CLI (`chaski`)
└── chaski-client       # Official async Rust SDK
web/                    # Embedded Web Console v7 (React + TypeScript -> single-file HTML)
sdks/                   # Zero-dependency Python & TypeScript SDKs
examples/               # Runnable reference patterns (`edaa-support-triage`, `patterns/`, `seed_demo.sh`)
docs/                   # Architecture design, roadmap & criterion benchmarks
deploy/                 # 3-node Raft Docker Compose, Helm chart, systemd unit & Prometheus config
```

## Documentation

- [Embedded Web Console v7 & API Explorer Guide](docs/guides/web-console.md)
- [Architecture & System Design](docs/design/00-architecture.md)
- [Implementation Roadmap](docs/design/01-roadmap.md)
- [Phase 1 Benchmarks](docs/benchmarks/phase-1.md)
- [Changelog](CHANGELOG.md)

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
