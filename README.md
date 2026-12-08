<p align="center">
  <img src="assets/logo.jpg" alt="Chaski Logo" width="240" />
</p>

<h1 align="center">CHASKI</h1>

<p align="center">
  <strong>An open-source event broker built for AI agents, written in Rust.</strong><br/>
  <em>One self-hosted binary for Event-Driven Agentic Architecture.</em>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="License: Apache-2.0" /></a>
  <img src="https://img.shields.io/badge/rust-1.90%2B-orange.svg" alt="MSRV: 1.90+" />
  <img src="https://img.shields.io/badge/version-0.1.0-green.svg" alt="Version: 0.1.0" />
</p>

---

## Vision

**Chaski** is a single, self-hosted Rust binary that gives a fleet of AI agents everything they need to communicate reliably, safely, and observably:

- **Durable Event Log** — Append-only partitioned streams, consumer groups, ack/nack, visibility timeouts, dead-letter streams, delayed delivery, key compaction, replay, and request-reply.
- **Contract-First Schema Registry** — JSON Schema, Avro, and Protobuf validation on every publish, compatibility enforcement, PII field markers, and a Confluent-compatible REST API.
- **Agent Runtime Layer** — Agent cards, capability-based routing, task lifecycle state machines, loop/budget/deadline interceptors, Human-in-the-Loop (HITL) approval streams, and shared versioned KV/object state.
- **Built-in AI Gateway** — OpenAI-compatible HTTP endpoint with multi-provider routing (OpenAI, Anthropic, Ollama, vLLM), fallbacks, circuit breakers, virtual keys, token/cost budget enforcement, caching, and guardrails.
- **Native Protocol Gateways** — Bidirectional **A2A v1.0** and **MCP 2026-07-28** server & client/proxy gateways.
- **Embedded Web Console** — Real-time web UI compiled directly into the binary for streams, task causation graphs, HITL approvals, schemas, agents, and LLM spend.
- **Security & Observability** — mTLS, JWT/OIDC, RBAC, multi-tenant namespaces, tamper-evident hash-chained audit logs, OpenTelemetry tracing, Prometheus metrics, and task replay.

## Core Principles

- **Single binary, single node first** — Raft clustering is additive (Phase 10) without rewriting storage or upper layers.
- **Contracts first** — No message enters a stream without passing schema validation (unless explicitly marked schemaless).
- **Everything is an event** — LLM calls, MCP tool invocations, task transitions, and policy decisions are appended to auditable, replayable streams.
- **Air-gap ready & zero telemetry** — Full support for local models (Ollama, vLLM) with zero phone-home.
- **Untrusted payload boundary** — Prompt injections in message payloads can never alter broker routing, authz, or control flow.

## Documentation

- [Architecture & System Design](docs/design/00-architecture.md)
- [Implementation Roadmap](docs/design/01-roadmap.md)
- [Phase 1 Benchmarks](docs/benchmarks/phase-1.md)

## Quick Start (v0.1.0)

```bash
# Install the CLI + single-binary server from crates.io
cargo install chaski-cli

# Start the broker (gRPC on :50051, HTTP/SSE/WS on :8080)
chaski server --data-dir ./data

# In another terminal: create a stream, publish, and tail
chaski streams create tasks --partitions 2
chaski streams publish tasks '{"goal":"analyze Q4 metrics"}' --key task-1
chaski tail tasks --from-beginning
```

Or run the self-contained Rust pub/sub + request-reply example:

```bash
cargo run -p chaski-client --example pubsub_reqrep
```

## Workspace Layout

```text
crates/
├── chaski-proto        # Protobuf & gRPC definitions
├── chaski-log          # Durable append-only log, storage traits & crash recovery
├── chaski-core         # CloudEvents envelope, consumer groups & interceptors
├── chaski-schema       # Schema registry (JSON Schema, Avro, Protobuf)
├── chaski-agents       # Agent registry, capability router, Task FSM & HITL
├── chaski-gateway-ai   # Built-in OpenAI-compatible AI Gateway
├── chaski-gateway-a2a  # Native A2A v1.0 gateway (server & client)
├── chaski-gateway-mcp  # Native MCP 2026-07-28 gateway (server & proxy)
├── chaski-auth         # mTLS, JWT/OIDC, API keys, RBAC, namespaces & audit
├── chaski-server       # Single-binary daemon + embedded Web Console
├── chaski-cli          # Operational CLI (`chaski`)
└── chaski-client       # Official async Rust SDK
web/                    # Embedded Web Console (React + TypeScript)
sdks/                   # Python & TypeScript SDKs
examples/               # Reference agentic patterns
deploy/                 # Docker, Helm chart & systemd
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
