# chaski

Umbrella crate for **CHASKI** — the open-source, single-binary Rust Agentic Event Broker developed by **[Daath.ai](https://daath.ai)**.

Docs & diagrams: **[chaski.daath.ai](https://chaski.daath.ai/)** · Repository: **[github.com/roanbrasil/chaski](https://github.com/roanbrasil/chaski)**

## Usage

```bash
# Default: async Rust gRPC client
cargo add chaski

# Enable embedded ChaskiDB, gateways, or full runtime
cargo add chaski --features db,gateways
cargo add chaski --features full
```

For the standalone `chaski` CLI binary:

```bash
cargo install chaski-cli
```

## Features

| Feature | Re-export | Description |
| :--- | :--- | :--- |
| `client` *(default)* | `chaski::client` | Async Rust gRPC SDK (`chaski-client`) |
| `proto` | `chaski::proto` | Protobuf & gRPC types (`chaski-proto`) |
| `log` | `chaski::log` | Durable append-only log & Raft consensus (`chaski-log`) |
| `core` | `chaski::core` | Broker engine, `CloudEvents`, queries & EIP (`chaski-core`) |
| `schema` | `chaski::schema` | Schema Registry & Semantic Contract Drift (`chaski-schema`) |
| `agents` | `chaski::agents` | DAGs, Sagas, HITL, Context Selector, Storm Guard (`chaski-agents`) |
| `auth` | `chaski::auth` | RBAC, Audit Chain, SSRF, Ed25519 Mandates, PII (`chaski-auth`) |
| `db` | `chaski::db` | Embedded `ChaskiDB` Hybrid Vector/GraphRAG (`chaski-db`) |
| `gateway-ai` | `chaski::gateway::ai` | AI Gateway & Event-Driven Semantic Cache (`chaski-gateway-ai`) |
| `gateway-a2a` | `chaski::gateway::a2a` | A2A `v1.0` gateway (`chaski-gateway-a2a`) |
| `gateway-mcp` | `chaski::gateway::mcp` | MCP `2026-07-28` gateway (`chaski-gateway-mcp`) |
| `gateways` | `chaski::gateway::*` | Enables `gateway-ai`, `gateway-a2a`, and `gateway-mcp` |
| `server` | `chaski::server` | Single-binary broker server library (`chaski-server`) |
| `full` | All above | Enables every library crate |

## License

Licensed under the [Apache License, Version 2.0](https://github.com/roanbrasil/chaski/blob/main/LICENSE).
