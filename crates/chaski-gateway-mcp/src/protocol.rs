//! MCP `2026-07-28` wire types, JSON-RPC 2.0 envelopes, and audit records.

use chaski_auth::Principal;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Primary MCP protocol version supported by Chaski.
pub const MCP_PROTOCOL_VERSION: &str = "2026-07-28";

/// Legacy MCP protocol version supported via the `initialize` compatibility shim.
pub const MCP_COMPAT_PROTOCOL_VERSION: &str = "2025-11-25";

/// System stream receiving every MCP tool invocation audit event.
pub const MCP_AUDIT_STREAM: &str = "_sys.audit.mcp";

/// JSON-RPC 2.0 request envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    /// Always `"2.0"`.
    #[serde(default = "default_jsonrpc")]
    pub jsonrpc: String,
    /// Optional request identifier (`None` for notifications).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<Value>,
    /// RPC method name (e.g. `"server/discover"`, `"tools/call"`).
    pub method: String,
    /// Optional structured parameters (may include `_meta`).
    #[serde(default)]
    pub params: Option<Value>,
}

fn default_jsonrpc() -> String {
    "2.0".to_owned()
}

/// JSON-RPC 2.0 response envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    /// Always `"2.0"`.
    pub jsonrpc: String,
    /// Echoed request ID.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<Value>,
    /// Result payload on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// Error object on failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

impl JsonRpcResponse {
    /// Constructs a successful JSON-RPC 2.0 response.
    #[must_use]
    pub fn ok(id: Option<Value>, result: Value) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            id,
            result: Some(result),
            error: None,
        }
    }

    /// Constructs an error JSON-RPC 2.0 response.
    #[must_use]
    pub fn err(id: Option<Value>, code: i32, message: impl Into<String>) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
                data: None,
            }),
        }
    }
}

/// JSON-RPC 2.0 error object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcError {
    /// Numeric JSON-RPC error code.
    pub code: i32,
    /// Human-readable error message.
    pub message: String,
    /// Optional structured error details.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

/// Server-to-client notification delivered over `subscriptions/listen`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcNotification {
    /// Always `"2.0"`.
    pub jsonrpc: String,
    /// Notification method (e.g. `"notifications/tools/list_changed"`).
    pub method: String,
    /// Optional notification payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

impl JsonRpcNotification {
    /// Builds a JSON-RPC 2.0 notification.
    #[must_use]
    pub fn new(method: impl Into<String>, params: Option<Value>) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            method: method.into(),
            params,
        }
    }
}

/// The JSON-RPC error for a protocol version this server does not speak.
pub const UNSUPPORTED_PROTOCOL_VERSION: i32 = -32022;
/// The JSON-RPC error for headers that contradict the request body.
pub const HEADER_MISMATCH: i32 = -32020;

/// Protocol versions this server speaks, in preference order.
pub const SUPPORTED_PROTOCOL_VERSIONS: [&str; 2] =
    [MCP_PROTOCOL_VERSION, MCP_COMPAT_PROTOCOL_VERSION];

/// Protocol version that a request names in `_meta`.
#[must_use]
pub fn requested_version(params: Option<&Value>) -> Option<&str> {
    params?
        .get("_meta")?
        .get("io.modelcontextprotocol/protocolVersion")?
        .as_str()
}

/// Adds what `2026-07-28` requires in every result. Earlier clients do not see these fields.
pub(crate) fn complete_result(method: &str, result: &mut Value, server: &ServerInfo) {
    let Some(fields) = result.as_object_mut() else {
        return;
    };
    fields.insert("resultType".to_owned(), "complete".into());
    if matches!(
        method,
        "server/discover" | "tools/list" | "resources/list" | "resources/read"
    ) {
        // The answer depends on the caller and can change at any time.
        fields.insert("ttlMs".to_owned(), 0.into());
        fields.insert("cacheScope".to_owned(), "private".into());
    }
    if let Some(meta) = fields
        .entry("_meta")
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
    {
        meta.insert(
            "io.modelcontextprotocol/serverInfo".to_owned(),
            serde_json::json!(server),
        );
    }
}

/// Per-request caller & routing context extracted from HTTP headers and `_meta`.
#[derive(Debug, Clone, Default)]
pub struct RequestContext {
    /// Calling agent identity (`X-Chaski-Agent-Id`).
    pub agent_id: String,
    /// Tenant namespace (`X-Chaski-Namespace`, defaults to `"default"`).
    pub namespace: String,
    /// Optional Chaski task ID (`X-Chaski-Task-Id`).
    pub task_id: String,
    /// W3C `traceparent` header.
    pub traceparent: String,
    /// MCP routing hint header (`Mcp-Method`).
    pub mcp_method: Option<String>,
    /// MCP routing hint header (`Mcp-Name`, e.g. tool name).
    pub mcp_name: Option<String>,
    /// Negotiated protocol version from `_meta["io.modelcontextprotocol/protocolVersion"]`.
    pub protocol_version: String,
    /// Identity proven by the transport. When set, it replaces `agent_id`; when `None`, the
    /// caller is refused as soon as enforcement is on.
    pub principal: Option<Principal>,
}

impl RequestContext {
    /// Binds the context to a proven identity, discarding the agent ID the client claimed.
    ///
    /// The namespace claimed by the client stays, because every tool checks it; an unset one
    /// falls back to the only namespace the credential can use.
    #[must_use]
    pub fn with_principal(mut self, principal: Principal) -> Self {
        principal
            .subject
            .strip_prefix("agent:")
            .unwrap_or(&principal.subject)
            .clone_into(&mut self.agent_id);
        if self.namespace.is_empty()
            && let Some(ns) = principal.namespaces.first().filter(|ns| *ns != "*")
        {
            self.namespace.clone_from(ns);
        }
        self.principal = Some(principal);
        self
    }

    /// Creates a minimal context for a given agent and namespace.
    #[must_use]
    pub fn for_agent(agent_id: impl Into<String>, namespace: impl Into<String>) -> Self {
        Self {
            agent_id: agent_id.into(),
            namespace: namespace.into(),
            protocol_version: MCP_PROTOCOL_VERSION.to_owned(),
            ..Self::default()
        }
    }

    /// Merges `_meta` protocol version from a JSON-RPC request's `params`.
    pub fn apply_meta(&mut self, params: Option<&Value>) {
        if let Some(version) = requested_version(params) {
            version.clone_into(&mut self.protocol_version);
        } else if self.protocol_version.is_empty() {
            MCP_PROTOCOL_VERSION.clone_into(&mut self.protocol_version);
        }
    }
}

/// Identity block returned by `server/discover` and `initialize`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerInfo {
    /// Server name.
    pub name: String,
    /// Server version.
    pub version: String,
}

/// Response to MCP `2026-07-28` `server/discover`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerDiscoverResult {
    /// Supported protocol versions in preference order.
    pub supported_versions: Vec<String>,
    /// Server identity.
    pub server_info: ServerInfo,
    /// Supported MCP capabilities (`tools`, `resources`, `subscriptions`, `extensions`).
    pub capabilities: Value,
}

/// MCP Tool descriptor returned by `tools/list`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpTool {
    /// Unique tool name (e.g. `"chaski_publish"` or `"github__create_issue"`).
    pub name: String,
    /// Human-readable description.
    pub description: String,
    /// JSON Schema for tool arguments.
    pub input_schema: Value,
    /// Optional tool annotations (e.g. `readOnlyHint`, `upstreamServer`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: BTreeMap<String, Value>,
}

/// Parameters for `tools/call`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCallParams {
    /// Tool name to execute.
    pub name: String,
    /// JSON object of tool arguments.
    #[serde(default)]
    pub arguments: Value,
}

/// Single content block inside a [`ToolCallResult`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ContentBlock {
    /// Plain text or JSON-encoded string content.
    Text {
        /// Text payload.
        text: String,
    },
}

impl ContentBlock {
    /// Creates a `text` content block.
    #[must_use]
    pub fn text(s: impl Into<String>) -> Self {
        Self::Text { text: s.into() }
    }

    /// Creates a `text` content block containing compact JSON.
    #[must_use]
    pub fn json(value: &Value) -> Self {
        Self::Text {
            text: value.to_string(),
        }
    }
}

/// Result returned by `tools/call`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallResult {
    /// Content blocks returned to the caller.
    pub content: Vec<ContentBlock>,
    /// Optional structured output payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured_content: Option<Value>,
    /// True if the tool invocation produced a domain error.
    #[serde(default)]
    pub is_error: bool,
}

impl ToolCallResult {
    /// Creates a successful result carrying both JSON text and `structuredContent`.
    #[must_use]
    pub fn ok_json(value: Value) -> Self {
        Self {
            content: vec![ContentBlock::json(&value)],
            structured_content: Some(value),
            is_error: false,
        }
    }

    /// Creates an error tool result (tool-level error, not JSON-RPC transport error).
    #[must_use]
    pub fn error_text(msg: impl Into<String>) -> Self {
        Self {
            content: vec![ContentBlock::text(msg)],
            structured_content: None,
            is_error: true,
        }
    }
}

/// MCP Resource descriptor returned by `resources/list`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpResource {
    /// Resource URI (e.g. `"chaski://streams"`, `"chaski://schemas/orders-value"`).
    pub uri: String,
    /// Human-readable resource name.
    pub name: String,
    /// Description.
    #[serde(default)]
    pub description: String,
    /// MIME type.
    #[serde(default = "default_mime")]
    pub mime_type: String,
}

fn default_mime() -> String {
    "application/json".to_owned()
}

/// Single resource content entry returned by `resources/read`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceContent {
    /// Resource URI.
    pub uri: String,
    /// MIME type.
    pub mime_type: String,
    /// UTF-8 text content.
    pub text: String,
}

/// Audit record published to `_sys.audit.mcp` for every tool invocation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpAuditRecord {
    /// Invoked tool name.
    pub tool_name: String,
    /// Upstream server name (`"builtin"` for broker tools).
    pub upstream_server: String,
    /// Calling agent ID.
    pub agent_id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Optional task ID.
    pub task_id: String,
    /// W3C `traceparent`.
    pub traceparent: String,
    /// Negotiated MCP protocol version.
    pub protocol_version: String,
    /// Outcome (`"ok"`, `"denied"`, `"rate_limited"`, `"error"`).
    pub status: String,
    /// Execution latency in milliseconds.
    pub latency_ms: u64,
    /// SHA-256 hex digest of the canonical arguments (avoids leaking secrets in audit logs).
    pub args_sha256: String,
    /// Optional error message on failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Timestamp in nanoseconds since Unix epoch.
    pub timestamp_ns: i64,
}
