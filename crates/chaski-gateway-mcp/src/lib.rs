//! Native Model Context Protocol (`MCP 2026-07-28`) Server & Proxy Gateway.
//!
//! - **MCP Server:** Exposes Chaski broker capabilities (`chaski_publish`, `chaski_request`,
//!   `chaski_task_status`, `chaski_list_agents`, `chaski_get_schema`, `chaski_list_streams`)
//!   and resources (`chaski://streams/...`, `chaski://schemas/...`, `chaski://agents`) over
//!   stateless Streamable HTTP JSON-RPC 2.0 (`server/discover`, `tools/*`, `resources/*`,
//!   `subscriptions/listen`, `io.modelcontextprotocol/tasks`, plus `2025-11-25` `initialize` shim).
//! - **MCP Proxy:** Federates external MCP servers with SSRF CIDR protection, per-agent and
//!   per-tool allowlists, sliding-window rate limits, auth token injection, automatic
//!   `AgentRegistry` capability bridging, and `_sys.audit.mcp` audit event emission.

pub mod error;
pub mod guardrails;
pub mod protocol;
pub mod proxy;
pub mod server;
pub mod ssrf;
pub mod triggers;

pub use error::{McpError, McpResult};
pub use guardrails::{GuardrailOutcome, McpGuardrail, PiiMaskingGuard, PromptInjectionGuard};
pub use protocol::{
    ContentBlock, HEADER_MISMATCH, JsonRpcError, JsonRpcNotification, JsonRpcRequest,
    JsonRpcResponse, MCP_AUDIT_STREAM, MCP_COMPAT_PROTOCOL_VERSION, MCP_PROTOCOL_VERSION,
    McpAuditRecord, McpResource, McpTool, RequestContext, ResourceContent,
    SUPPORTED_PROTOCOL_VERSIONS, ServerDiscoverResult, ServerInfo, ToolCallParams, ToolCallResult,
    UNSUPPORTED_PROTOCOL_VERSION, requested_version,
};
pub use proxy::{
    McpProxy, MockToolHandler, MockUpstreamTransport, StreamableHttpUpstream, UpstreamServerConfig,
    UpstreamServerSummary, UpstreamTransport,
};
pub use server::{McpGateway, McpGatewayStats};
pub use ssrf::validate_upstream_url;
pub use triggers::{
    EventsPollParams, EventsPollResult, PollCursor, TriggerEventItem, WebhookDeliveryReport,
    WebhookTriggerConfig, WebhookTriggerManager, WebhookTriggerSummary, poll_stream_events,
    sign_webhook_payload, verify_webhook_signature,
};
