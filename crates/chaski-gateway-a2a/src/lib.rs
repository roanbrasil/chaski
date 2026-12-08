//! Native `Agent2Agent` (`A2A v1.0`) Server & Client Federation Gateway.
//!
//! - **A2A Server:** Serves dynamic, optionally signed `/.well-known/agent-card.json` aggregated
//!   from `AgentRegistry`, supports JSON-RPC 2.0 (`POST /a2a`), HTTP+JSON REST (`/a2a/v1/*`),
//!   SSE streaming (`message/stream`, `tasks/subscribe`), 1-to-1 Task FSM mapping, and
//!   SSRF-protected push notification webhooks.
//! - **A2A Client Federation:** Discovers external A2A `v1.0` agents via their Agent Cards,
//!   bridges their skills into `AgentRegistry` as `a2a-remote:<name>`, and delegates tasks
//!   seamlessly across agent boundaries.

pub mod client;
pub mod error;
pub mod gateway;
pub mod protocol;
pub mod ssrf;

pub use client::{
    A2aClient, HttpA2aTransport, MockA2aHandler, MockA2aTransport, RemoteA2aConfig,
    RemoteA2aSummary, RemoteA2aTransport,
};
pub use error::{A2aError, A2aResult};
pub use gateway::{A2aGateway, A2aGatewayStats};
pub use protocol::{
    A2A_AUDIT_STREAM, A2A_PROTOCOL_VERSION, A2aAgentCard, A2aArtifact, A2aCapabilities, A2aMessage,
    A2aPart, A2aRpcError, A2aRpcRequest, A2aRpcResponse, A2aSkill, A2aStreamEvent, A2aTask,
    A2aTaskState, A2aTaskStatus, AgentCardSignature, AgentInterface, PushNotificationConfig,
    SendMessageParams,
};
pub use ssrf::validate_a2a_url;
