# CHASKI — Event-Driven Agentic Architecture Runtime

[Revisão de arquitetura por capítulo e critérios de alta disponibilidade](design/edaa-review.md)

<div align="center" markdown>
![Chaski Logo](assets/logo.jpg){ width="160" style="border-radius: 14px;" }

**Developed by [Daath.ai](https://daath.ai)**
</div>

**CHASKI** is an open-source (Apache-2.0), **single-binary Rust** event broker and embedded Hybrid Vector/GraphRAG database (`ChaskiDB`) engineered specifically for **Event-Driven Agentic Architectures (EDAA)**.

No JVM, no ZooKeeper, no external vector DB, and no brittle point-to-point RPC mesh — start one binary and get durable streams, MCP + A2A gateways, `ChaskiDB`, Zero-Trust security, and an embedded Web Console.

---

## High-Level Architecture

```mermaid
flowchart LR
    Agents["AI Agents (Python / TS / Rust / MCP / A2A)"] -->|HTTP / gRPC / SSE / WS| Ingress["Zero-Trust Ingress\nRBAC • Ed25519 • Guardrails • PII AES-GCM"]
    Ingress --> Log["Durable Segmented Log\nPartitions • Consumer Groups"]
    Log --> Routing["Event Routing & EIP\nPipes • Wire Tap • Splitter • Priority • Windows"]
    Log --> Orchestration["Agentic Orchestration\nDAGs • Sagas • Scatter-Gather • Goals • HITL"]
    Log --> Connect["Chaski Connect\nStreaming RAG • Stream-Graph Join • Iceberg/Lance"]
    Connect <--> DB["ChaskiDB (Embedded redb)\nHNSW SQ8 + BM25 RRF + Temporal Graph + HippoRAG PPR"]
    Orchestration --> Gateways["Native Gateways\nAI Gateway • MCP 2026-07-28 (Sandbox) • A2A v1.0"]
```

---

## Core Capabilities

| Pillar | What's Built Into the Single Binary |
| :--- | :--- |
| **Event Broker & Streaming** | Partitioned durable segmented log, consumer groups, DLQ, Schema Registry (JSON/Avro/Protobuf), NDJSON Snapshots, SQL-like stream queries, Raft consensus. |
| **ChaskiDB & Chaski Connect** | Embedded `redb` Hybrid Vector (`HNSW` + `SQ8` + `MMR`) + `BM25` (`RRF`) + Temporal Knowledge Graph + HippoRAG Personalized PageRank, plus `chaski_db_sink`, `graph_rag_enricher`, and `lakehouse_sink` (Iceberg v2 / Lance / NDJSON). |
| **Agentic & EIP Patterns** | Event-sourced DAGs & Sagas, Versioned Prompt Registry, Scatter-Gather, Reflection Guard, Eval Drift Gate, Budget Guard (`402`), Wire Tap, Message Splitter, Priority Channel (anti-starvation aging), Goal Watchdog, Feedback Loop, Reasoning Policy Enforcement. |
| **Zero-Trust Security & Compliance** | RBAC/ACL + Live Policy-as-Events, Tamper-Evident Audit Chain, SSRF Egress Firewall, Data-Plane Secret Redaction & Prompt-Injection Guardrails, Ed25519 Provenance & Delegation Chains, PII `AES-256-GCM` & Crypto-Shredding (LGPD/GDPR), Tool Sandboxing & Auto-HITL. |
| **Discovery & Protocols** | OpenAPI 3.1 (`/openapi.json`, `/docs`), AsyncAPI 3.0 (`/asyncapi.json`), LLMAPI 1.0 (`/llmapi.json`, `/llms.txt`), AAIF `AGENTS.md` (`/AGENTS.md`), CSA/OWASP `AgBOM` (`/agbom.json`), MCP `2026-07-28` (`/mcp`), A2A `v1.0` (`/.well-known/agent-card.json`), Prometheus (`/metrics`). |

---

## Quickstart in 30 Seconds

```bash
# Build & launch the single binary (HTTP :8080, gRPC :9090, Web Console /ui)
cargo run --release -p chaski-cli -- server --data-dir ./chaski-data

# Open the embedded Web Console or Interactive API Docs
open http://127.0.0.1:8080/ui
open http://127.0.0.1:8080/docs
```

[Get Started with SDKs](guides/quickstart.md){ .md-button .md-button--primary }
[Explore Diagrams Gallery](diagrams.md){ .md-button }
