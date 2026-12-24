//! Umbrella crate for **CHASKI** — the open-source, single-binary Rust Agentic Event Broker
//! developed by [Daath.ai](https://daath.ai).
//!
//! Documentation & architecture diagrams: <https://chaski.daath.ai/>
//!
//! # Feature Flags
//!
//! By default only the lightweight async gRPC [`client`] is enabled. Enable additional crates
//! via Cargo features:
//!
//! - `client` *(default)* — official async Rust gRPC SDK (`chaski-client`)
//! - `proto` — Protobuf & gRPC definitions (`chaski-proto`)
//! - `log` — durable append-only log & Raft consensus (`chaski-log`)
//! - `core` — broker engine, `CloudEvents` envelope, queries, pipes & windows (`chaski-core`)
//! - `schema` — JSON/Avro/Protobuf Schema Registry & semantic contract drift (`chaski-schema`)
//! - `agents` — agent registry, DAGs, Sagas, HITL, context selector & storm guard (`chaski-agents`)
//! - `auth` — Zero-Trust RBAC, audit chain, SSRF firewall, Ed25519 mandates & PII (`chaski-auth`)
//! - `db` — embedded Hybrid Vector/BM25/GraphRAG database (`chaski-db`)
//! - `gateway-ai`, `gateway-a2a`, `gateway-mcp` (or `gateways` for all three)
//! - `server` — single-binary broker server library (`chaski-server`)
//! - `full` — enables all library crates
//!
//! For the standalone `chaski` CLI binary, install `chaski-cli` (`cargo install chaski-cli`).

#[cfg(feature = "proto")]
pub use chaski_proto as proto;

#[cfg(feature = "log")]
pub use chaski_log as log;

#[cfg(feature = "core")]
pub use chaski_core as core;

#[cfg(feature = "schema")]
pub use chaski_schema as schema;

#[cfg(feature = "agents")]
pub use chaski_agents as agents;

#[cfg(feature = "auth")]
pub use chaski_auth as auth;

#[cfg(feature = "db")]
pub use chaski_db as db;

#[cfg(feature = "server")]
pub use chaski_server as server;

#[cfg(feature = "client")]
pub use chaski_client as client;

/// Built-in protocol gateways (`ai`, `a2a`, `mcp`).
#[cfg(any(
    feature = "gateway-ai",
    feature = "gateway-a2a",
    feature = "gateway-mcp"
))]
pub mod gateway {
    #[cfg(feature = "gateway-ai")]
    pub use chaski_gateway_ai as ai;

    #[cfg(feature = "gateway-a2a")]
    pub use chaski_gateway_a2a as a2a;

    #[cfg(feature = "gateway-mcp")]
    pub use chaski_gateway_mcp as mcp;
}
