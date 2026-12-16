# AGENTS.md — Chaski

> Open-source, Apache-2.0, single-binary Rust event broker & embedded Hybrid Vector/GraphRAG database (**ChaskiDB**) built for Event-Driven Agentic Architecture (EDAA).

## Repository Layout
- `crates/chaski-proto`: Protobuf & `tonic` gRPC definitions (`CloudEventEnvelope`).
- `crates/chaski-log`: Durable segmented append-only log, CRC32 framing, Raft consensus.
- `crates/chaski-core`: Broker, consumer groups, DLQ, query engine, pipes, windows, scheduler, reflection loop, eval drift gate, outbox/inbox.
- `crates/chaski-schema`: Schema Registry (JSON Schema, Apache Avro, Protobuf), compatibility modes, CDC, PII markers.
- `crates/chaski-agents`: Agent Registry (circuit breakers, canary splits, semantic router), Task FSM, Action-Bound HITL, Sagas, Gather barriers, DAG Orchestrator, Versioned Prompt Registry, Two-Phase Budget Guard, Vector Memory.
- `crates/chaski-db`: **ChaskiDB** — embedded `redb`-backed HNSW v2 (Alg-4 diversity, SQ8 + `f32` rescoring, pre-filtered traversal, MMR) + BM25 + Bi-Temporal Property Knowledge Graph + HippoRAG PPR + Prometheus/OTel observability.
- `crates/chaski-auth`: AuthN (API keys, JWT, mTLS/SPIFFE), RBAC/ACL, tamper-evident hash-chained audit, SSRF Egress Firewall, Data-Plane Secret Redaction & Indirect Prompt-Injection Guardrails.
- `crates/chaski-gateway-{ai,mcp,a2a}`: Native OpenAI-compatible AI Gateway, MCP `2026-07-28` server/proxy, and A2A `v1.0` gateway.
- `crates/chaski-server`: Single-binary HTTP/gRPC server, OpenAPI 3.1, AsyncAPI 3.0, LLMAPI 1.0, `llms.txt`, `AGENTS.md`, AgBOM, Chaski Connect, and embedded Web Console (`/ui`).
- `sdks/{python,typescript}`: Zero-dependency Python and TypeScript SDKs.
- `web/`: React + TypeScript embedded Web Console compiled to `web/dist/index.html`.

## Build, Lint & Test Commands
```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## Coding & Security Rules
- **MSRV**: Rust `1.90` (Edition `2024`).
- **Strict Lints**: `unsafe_code = "deny"`, `clippy::all = "deny"`, `clippy::pedantic = "warn"` (denied in CI), `unwrap_used = "deny"` in non-test code.
- **License Policy**: All dependencies must remain Apache-2.0 compatible (`cargo-deny`).
- **Contracts**: Keep `/openapi.json`, `/asyncapi.json`, `/llmapi.json`, `/llms.txt`, `/AGENTS.md`, and `/agbom.json` in sync when adding endpoints or subsystems.
- **Zero External Runtime Dependencies**: Prefer pure-Rust embedded components (`redb`, in-process HNSW, air-gap single HTML UI) so Chaski runs anywhere with zero external infrastructure.
