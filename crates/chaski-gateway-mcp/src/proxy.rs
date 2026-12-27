//! MCP Proxy: upstream server federation, `AgentRegistry` capability bridging,
//! per-agent allowlists, rate limiting, and auth token injection.
//!
//! Registrations are saved with the tools that were discovered. The connection is made on the
//! first call, and its address is checked again then, also after a restart.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use chaski_agents::{AgentCard, AgentRegistry, CapabilitySpec};
use chaski_auth::outbound_client;
use chaski_core::{Durable, Registry, normalize_namespace, now_ns};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::error::{McpError, McpResult};
use crate::protocol::{
    JsonRpcRequest, JsonRpcResponse, MCP_PROTOCOL_VERSION, McpTool, RequestContext, ToolCallResult,
};
use crate::ssrf::validate_upstream_url;

/// Configuration for registering an external upstream MCP server in [`McpProxy`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpstreamServerConfig {
    /// Logical unique server name (e.g. `"github"`, `"postgres"`, `"slack"`).
    pub name: String,
    /// Stateless Streamable HTTP endpoint (e.g. `"https://mcp.example.com/mcp"`).
    pub endpoint: String,
    /// Tenant namespace where bridged capabilities are registered.
    #[serde(default = "default_ns")]
    pub namespace: String,
    /// Optional header name used for upstream auth injection (defaults to `"Authorization"`).
    #[serde(default = "default_auth_header")]
    pub auth_header: String,
    /// Optional secret token injected into upstream requests (e.g. `"Bearer ghp_..."`).
    /// Never returned in list/inspect APIs.
    #[serde(default, skip_serializing)]
    pub auth_token: Option<String>,
    /// Agent IDs permitted to invoke tools on this server (empty = allow all agents).
    #[serde(default)]
    pub allowed_agents: Vec<String>,
    /// Tool names exposed from this server (empty = allow all discovered tools).
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    /// Maximum tool calls per minute across this upstream server (`0` = unlimited).
    #[serde(default)]
    pub rate_limit_rpm: u32,
    /// Upstream HTTP request timeout in milliseconds.
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// Allow private/loopback endpoints (default `false` — SSRF guard active).
    #[serde(default)]
    pub allow_private_urls: bool,
}

fn default_ns() -> String {
    "default".to_owned()
}

fn default_auth_header() -> String {
    "Authorization".to_owned()
}

const fn default_timeout_ms() -> u64 {
    15_000
}

/// Public summary of a registered upstream MCP server (redacts `auth_token`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpstreamServerSummary {
    /// Server name.
    pub name: String,
    /// Upstream endpoint URL.
    pub endpoint: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Whether an auth token is configured.
    pub has_auth_token: bool,
    /// Allowed agent IDs (empty = all).
    pub allowed_agents: Vec<String>,
    /// Allowed tool names (empty = all).
    pub allowed_tools: Vec<String>,
    /// Per-minute rate limit (`0` = unlimited).
    pub rate_limit_rpm: u32,
    /// Discovered tools from this server.
    pub tools: Vec<McpTool>,
    /// Bridged `AgentRegistry` agent ID (`mcp-proxy:<name>`).
    pub bridged_agent_id: String,
}

/// Pluggable transport for talking to an upstream MCP server.
#[async_trait]
pub trait UpstreamTransport: Send + Sync + std::fmt::Debug {
    /// Discovers tools advertised by the upstream MCP server via `tools/list`.
    async fn list_tools(&self) -> McpResult<Vec<McpTool>>;

    /// Invokes a tool on the upstream MCP server via `tools/call`.
    async fn call_tool(
        &self,
        tool_name: &str,
        arguments: Value,
        ctx: &RequestContext,
    ) -> McpResult<ToolCallResult>;
}

/// Real MCP `2026-07-28` Stateless Streamable HTTP upstream client.
#[derive(Debug)]
pub struct StreamableHttpUpstream {
    server_name: String,
    endpoint: String,
    auth_header: String,
    auth_token: Option<String>,
    client: reqwest::Client,
}

impl StreamableHttpUpstream {
    /// Creates a new Streamable HTTP upstream transport.
    ///
    /// # Errors
    /// Returns [`McpError::Upstream`] if the HTTP client cannot be constructed.
    pub fn new(config: &UpstreamServerConfig) -> McpResult<Self> {
        let client = outbound_client(
            Duration::from_millis(config.timeout_ms.max(100)),
            config.allow_private_urls,
        )
        .map_err(|e| McpError::Upstream {
            server: config.name.clone(),
            message: format!("failed to build HTTP client: {e}"),
        })?;
        Ok(Self {
            server_name: config.name.clone(),
            endpoint: config.endpoint.clone(),
            auth_header: config.auth_header.clone(),
            auth_token: config.auth_token.clone(),
            client,
        })
    }

    async fn rpc_call(
        &self,
        method: &str,
        mcp_name: Option<&str>,
        params: Value,
        traceparent: &str,
    ) -> McpResult<Value> {
        let req_body = JsonRpcRequest {
            jsonrpc: "2.0".to_owned(),
            id: Some(Value::String(Uuid::now_v7().to_string())),
            method: method.to_owned(),
            params: Some(params),
        };

        let mut builder = self
            .client
            .post(&self.endpoint)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream")
            .header("MCP-Protocol-Version", MCP_PROTOCOL_VERSION)
            .header("Mcp-Method", method);

        if let Some(name) = mcp_name {
            builder = builder.header("Mcp-Name", name);
        }
        if !traceparent.is_empty() {
            builder = builder.header("traceparent", traceparent);
        }
        if let Some(token) = &self.auth_token {
            builder = builder.header(&self.auth_header, token);
        }

        let resp = builder
            .json(&req_body)
            .send()
            .await
            .map_err(|e| McpError::Upstream {
                server: self.server_name.clone(),
                message: format!("HTTP request failed: {e}"),
            })?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(McpError::Upstream {
                server: self.server_name.clone(),
                message: format!("HTTP {status}: {body}"),
            });
        }

        let streamed = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("text/event-stream"));
        let body = resp.text().await.map_err(|e| McpError::Upstream {
            server: self.server_name.clone(),
            message: format!("could not read the response: {e}"),
        })?;
        let answer = if streamed {
            sse_answer(&body).unwrap_or_default()
        } else {
            body
        };
        let rpc: JsonRpcResponse =
            serde_json::from_str(&answer).map_err(|e| McpError::Upstream {
                server: self.server_name.clone(),
                message: format!("invalid JSON-RPC response: {e}"),
            })?;

        if let Some(err) = rpc.error {
            return Err(McpError::Upstream {
                server: self.server_name.clone(),
                message: format!("RPC error {}: {}", err.code, err.message),
            });
        }

        Ok(rpc.result.unwrap_or(Value::Null))
    }
}

fn request_meta() -> Value {
    json!({
        "io.modelcontextprotocol/protocolVersion": MCP_PROTOCOL_VERSION,
        "io.modelcontextprotocol/clientInfo": {
            "name": "chaski-mcp-gateway",
            "version": env!("CARGO_PKG_VERSION")
        },
        "io.modelcontextprotocol/clientCapabilities": {}
    })
}

/// The response in an SSE body. Notifications before it have a method and are skipped.
fn sse_answer(body: &str) -> Option<String> {
    body.replace("\r\n", "\n")
        .split("\n\n")
        .map(|event| {
            let data = event.lines().filter_map(|l| l.strip_prefix("data:"));
            data.map(|l| l.strip_prefix(' ').unwrap_or(l))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .find(|data| {
            serde_json::from_str::<Value>(data)
                .is_ok_and(|v| v.get("result").is_some() || v.get("error").is_some())
        })
}

#[async_trait]
impl UpstreamTransport for StreamableHttpUpstream {
    async fn list_tools(&self) -> McpResult<Vec<McpTool>> {
        let params = json!({
            "_meta": request_meta()
        });
        let result = self.rpc_call("tools/list", None, params, "").await?;
        let tools_val = result.get("tools").cloned().unwrap_or_else(|| json!([]));
        let tools: Vec<McpTool> =
            serde_json::from_value(tools_val).map_err(|e| McpError::Upstream {
                server: self.server_name.clone(),
                message: format!("invalid tools/list payload: {e}"),
            })?;
        Ok(tools)
    }

    async fn call_tool(
        &self,
        tool_name: &str,
        arguments: Value,
        ctx: &RequestContext,
    ) -> McpResult<ToolCallResult> {
        let params = json!({
            "name": tool_name,
            "arguments": arguments,
            "_meta": request_meta()
        });
        let result = self
            .rpc_call("tools/call", Some(tool_name), params, &ctx.traceparent)
            .await?;
        serde_json::from_value(result).map_err(|e| McpError::Upstream {
            server: self.server_name.clone(),
            message: format!("invalid tools/call result: {e}"),
        })
    }
}

/// Callback type for [`MockUpstreamTransport`].
pub type MockToolHandler = Arc<dyn Fn(&str, Value) -> McpResult<ToolCallResult> + Send + Sync>;

/// Deterministic in-memory upstream MCP server for air-gapped demos and tests.
pub struct MockUpstreamTransport {
    tools: Vec<McpTool>,
    handler: MockToolHandler,
}

impl std::fmt::Debug for MockUpstreamTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockUpstreamTransport")
            .field("tools", &self.tools.len())
            .finish_non_exhaustive()
    }
}

impl MockUpstreamTransport {
    /// Creates a mock upstream transport with static tool definitions and an execution handler.
    pub fn new(tools: Vec<McpTool>, handler: MockToolHandler) -> Self {
        Self { tools, handler }
    }
}

#[async_trait]
impl UpstreamTransport for MockUpstreamTransport {
    async fn list_tools(&self) -> McpResult<Vec<McpTool>> {
        Ok(self.tools.clone())
    }

    async fn call_tool(
        &self,
        tool_name: &str,
        arguments: Value,
        _ctx: &RequestContext,
    ) -> McpResult<ToolCallResult> {
        (self.handler)(tool_name, arguments)
    }
}

/// Saved form of a registration. The token is a separate field because `config` never serializes
/// it.
#[derive(Clone, Serialize, Deserialize)]
struct SavedUpstream {
    /// Differs for every registration, so that a changed one is noticed.
    registration: Uuid,
    config: UpstreamServerConfig,
    auth_token: Option<String>,
    tools: Vec<McpTool>,
}

impl SavedUpstream {
    fn bridged_agent_id(&self) -> String {
        format!("mcp-proxy:{}", self.config.name)
    }

    fn summary(&self) -> UpstreamServerSummary {
        UpstreamServerSummary {
            name: self.config.name.clone(),
            endpoint: self.config.endpoint.clone(),
            namespace: self.config.namespace.clone(),
            has_auth_token: self.auth_token.is_some(),
            allowed_agents: self.config.allowed_agents.clone(),
            allowed_tools: self.config.allowed_tools.clone(),
            rate_limit_rpm: self.config.rate_limit_rpm,
            tools: self.tools.clone(),
            bridged_agent_id: self.bridged_agent_id(),
        }
    }
}

/// The connection of this process to a registered server.
#[derive(Debug)]
struct Connection {
    registration: Uuid,
    transport: Arc<dyn UpstreamTransport>,
    /// Sliding 60-second window of invocation timestamps (ns) for rate limiting.
    call_timestamps_ns: Mutex<VecDeque<i64>>,
}

impl Connection {
    fn new(registration: Uuid, transport: Arc<dyn UpstreamTransport>) -> Arc<Self> {
        Arc::new(Self {
            registration,
            transport,
            call_timestamps_ns: Mutex::default(),
        })
    }
}

/// Manages federated upstream MCP servers, bridging their tools into [`AgentRegistry`]
/// and enforcing allowlists + rate limits.
#[derive(Debug)]
pub struct McpProxy {
    servers: Registry<SavedUpstream>,
    connections: std::sync::Mutex<HashMap<String, Arc<Connection>>>,
    agent_registry: Arc<AgentRegistry>,
}

impl McpProxy {
    /// Creates a new MCP proxy bound to `agent_registry`.
    #[must_use]
    pub fn new(agent_registry: Arc<AgentRegistry>) -> Self {
        Self {
            servers: Registry::default(),
            connections: std::sync::Mutex::default(),
            agent_registry,
        }
    }

    /// Restores the servers saved in `durable` and keeps them up to date.
    ///
    /// # Errors
    /// Returns [`McpError::Broker`] if saved servers cannot be read.
    pub fn with_durable(mut self, durable: Durable) -> McpResult<Self> {
        self.servers = Registry::open(durable)?;
        Ok(self)
    }

    fn connections(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<Connection>>> {
        self.connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The connection to `server`, made anew after a restart or a changed registration.
    fn connect(&self, server: &SavedUpstream) -> McpResult<Arc<Connection>> {
        let mut connections = self.connections();
        if let Some(open) = connections.get(&server.config.name)
            && open.registration == server.registration
        {
            return Ok(Arc::clone(open));
        }
        validate_upstream_url(&server.config.endpoint, server.config.allow_private_urls)?;
        let transport = StreamableHttpUpstream::new(&UpstreamServerConfig {
            auth_token: server.auth_token.clone(),
            ..server.config.clone()
        })?;
        let open = Connection::new(server.registration, Arc::new(transport));
        connections.insert(server.config.name.clone(), Arc::clone(&open));
        Ok(open)
    }

    /// Registers an upstream MCP server over Streamable HTTP, validates SSRF,
    /// discovers its tools, and bridges them into [`AgentRegistry`].
    ///
    /// # Errors
    /// Returns [`McpError::SsrfBlocked`], [`McpError::InvalidParams`], or [`McpError::Upstream`].
    pub async fn register_http_server(
        &self,
        config: UpstreamServerConfig,
    ) -> McpResult<UpstreamServerSummary> {
        validate_upstream_url(&config.endpoint, config.allow_private_urls)?;
        let transport = Arc::new(StreamableHttpUpstream::new(&config)?);
        self.register_with_transport(config, transport).await
    }

    /// Registers an upstream MCP server with a custom [`UpstreamTransport`] (e.g. mock).
    ///
    /// # Errors
    /// Returns [`McpError::InvalidParams`], [`McpError::SsrfBlocked`], or [`McpError::Upstream`].
    /// Also fails if the registration cannot be saved.
    pub async fn register_with_transport(
        &self,
        mut config: UpstreamServerConfig,
        transport: Arc<dyn UpstreamTransport>,
    ) -> McpResult<UpstreamServerSummary> {
        if config.name.trim().is_empty() || config.name.contains("__") {
            return Err(McpError::InvalidParams(
                "upstream server name must be non-empty and must not contain '__'".to_owned(),
            ));
        }
        validate_upstream_url(&config.endpoint, config.allow_private_urls)?;
        config.namespace = normalize_namespace(&config.namespace);

        let discovered = transport.list_tools().await?;
        let filtered_tools: Vec<McpTool> = if config.allowed_tools.is_empty() {
            discovered
        } else {
            discovered
                .into_iter()
                .filter(|t| config.allowed_tools.iter().any(|a| a == &t.name))
                .collect()
        };

        let capabilities = filtered_tools
            .iter()
            .map(|t| CapabilitySpec {
                name: format!("mcp.{}.{}", config.name, t.name),
                description: t.description.clone(),
                input_schema_id: 0,
                output_schema_id: 0,
            })
            .collect();

        let mut metadata = BTreeMap::new();
        metadata.insert("kind".to_owned(), "mcp-proxy".to_owned());
        metadata.insert("mcp_server".to_owned(), config.name.clone());
        metadata.insert("endpoint".to_owned(), config.endpoint.clone());

        let auth_token = config.auth_token.take();
        let server = SavedUpstream {
            registration: Uuid::now_v7(),
            config,
            auth_token,
            tools: filtered_tools,
        };
        let name = server.config.name.clone();
        self.servers
            .change(|all| {
                all.insert(name.clone(), server.clone());
                Ok(())
            })
            .await?;
        self.connections()
            .insert(name, Connection::new(server.registration, transport));

        // If this fails, the caller registers again and repeats both steps.
        self.agent_registry
            .register_permanent(AgentCard {
                agent_id: server.bridged_agent_id(),
                namespace: server.config.namespace.clone(),
                name: format!("MCP Proxy ({})", server.config.name),
                version: MCP_PROTOCOL_VERSION.to_owned(),
                model: "mcp-upstream".to_owned(),
                capabilities,
                max_concurrency: 64,
                in_flight: 0,
                heartbeat_ttl_ms: 0,
                last_heartbeat_ns: now_ns(),
                metadata,
            })
            .await?;
        Ok(server.summary())
    }

    /// Unregisters an upstream MCP server and removes its bridged agent from [`AgentRegistry`].
    /// Returns whether it was registered.
    ///
    /// # Errors
    /// Fails if the change cannot be saved.
    pub async fn unregister_server(&self, name: &str) -> McpResult<bool> {
        let Some(server) = self.servers.get(name) else {
            return Ok(false);
        };
        self.agent_registry
            .deregister(&server.config.namespace, &server.bridged_agent_id())
            .await?;
        let removed = self
            .servers
            .change(|all| Ok(all.remove(name).is_some()))
            .await?;
        self.connections().remove(name);
        Ok(removed)
    }

    /// Lists all registered upstream servers (with auth tokens redacted).
    #[must_use]
    pub fn list_servers(&self) -> Vec<UpstreamServerSummary> {
        let mut out: Vec<UpstreamServerSummary> = self
            .servers
            .read(|all| all.values().map(SavedUpstream::summary).collect());
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    /// Returns the namespace that owns upstream `name`.
    #[must_use]
    pub fn server_namespace(&self, name: &str) -> Option<String> {
        self.servers.get(name).map(|server| server.config.namespace)
    }

    /// Returns the proxied tools of `agent_id` in the namespaces accepted by `visible`, named
    /// `<server>__<tool>`.
    pub fn list_proxied_tools_for(
        &self,
        agent_id: &str,
        visible: impl Fn(&str) -> bool,
    ) -> Vec<McpTool> {
        let mut tools = Vec::new();
        let servers: Vec<SavedUpstream> = self.servers.read(|all| all.values().cloned().collect());
        for entry in servers {
            if !is_agent_allowed(&entry.config.allowed_agents, agent_id)
                || !visible(&entry.config.namespace)
            {
                continue;
            }
            for tool in &entry.tools {
                let mut annotations = tool.annotations.clone();
                annotations.insert(
                    "upstreamServer".to_owned(),
                    Value::String(entry.config.name.clone()),
                );
                annotations.insert("upstreamTool".to_owned(), Value::String(tool.name.clone()));
                tools.push(McpTool {
                    name: format!("{}__{}", entry.config.name, tool.name),
                    description: format!("[{}] {}", entry.config.name, tool.description),
                    input_schema: tool.input_schema.clone(),
                    annotations,
                });
            }
        }
        tools.sort_by(|a, b| a.name.cmp(&b.name));
        tools
    }

    /// Invokes a proxied tool (`<server>__<tool>`) after checking allowlists and rate limits.
    ///
    /// # Errors
    /// Returns [`McpError::NotFound`], [`McpError::Forbidden`], [`McpError::RateLimited`],
    /// or [`McpError::Upstream`].
    pub async fn call_proxied_tool(
        &self,
        server_name: &str,
        tool_name: &str,
        arguments: Value,
        ctx: &RequestContext,
    ) -> McpResult<ToolCallResult> {
        let entry = self
            .servers
            .get(server_name)
            .ok_or_else(|| McpError::NotFound(format!("upstream MCP server '{server_name}'")))?;

        if !is_agent_allowed(&entry.config.allowed_agents, &ctx.agent_id) {
            return Err(McpError::Forbidden(format!(
                "agent '{}' is not allowed to call upstream server '{server_name}'",
                ctx.agent_id
            )));
        }

        if !entry.tools.iter().any(|t| t.name == tool_name) {
            return Err(McpError::NotFound(format!(
                "tool '{tool_name}' on upstream server '{server_name}'"
            )));
        }

        let connection = self.connect(&entry)?;
        if entry.config.rate_limit_rpm > 0 {
            let now = now_ns();
            let window_ns = 60_i64 * 1_000_000_000_i64;
            let mut ts = connection.call_timestamps_ns.lock().await;
            while let Some(&front) = ts.front() {
                if now.saturating_sub(front) > window_ns {
                    ts.pop_front();
                } else {
                    break;
                }
            }
            if ts.len() >= entry.config.rate_limit_rpm as usize {
                return Err(McpError::RateLimited(format!(
                    "upstream server '{server_name}' exceeded {} rpm",
                    entry.config.rate_limit_rpm
                )));
            }
            ts.push_back(now);
        }

        connection
            .transport
            .call_tool(tool_name, arguments, ctx)
            .await
    }

    /// Returns `(server_count, total_proxied_tool_count)`.
    #[must_use]
    pub fn counts(&self) -> (usize, usize) {
        self.servers.read(|all| {
            let tools = all.values().map(|server| server.tools.len()).sum();
            (all.len(), tools)
        })
    }
}

fn is_agent_allowed(allowed_agents: &[String], agent_id: &str) -> bool {
    if allowed_agents.is_empty() {
        return true;
    }
    if agent_id.is_empty() {
        return false;
    }
    allowed_agents.iter().any(|a| a == agent_id || a == "*")
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use chaski_core::RegistryStore;

    use super::*;

    #[derive(Debug, Default)]
    struct Memory(std::sync::Mutex<HashMap<String, Vec<u8>>>);

    impl RegistryStore for Memory {
        fn read(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
            Ok(self.0.lock().unwrap().get(key).cloned())
        }
        fn write(&self, key: &str, value: &[u8]) -> Result<(), String> {
            self.0.lock().unwrap().insert(key.into(), value.into());
            Ok(())
        }
    }

    #[tokio::test]
    async fn the_address_of_a_restored_server_is_checked_again() {
        let store = Arc::new(Memory::default());
        let open = || {
            McpProxy::new(Arc::default())
                .with_durable(Durable::new(store.clone(), "servers"))
                .unwrap()
        };
        let tool = json!({ "name": "t", "description": "", "inputSchema": {} });
        let mock = MockUpstreamTransport::new(
            vec![serde_json::from_value(tool).unwrap()],
            Arc::new(|_, _| Err(McpError::NotFound("mock".to_owned()))),
        );
        let config = json!({ "name": "s", "endpoint": "http://127.0.0.1:1/mcp",
            "allow_private_urls": true });
        let config = serde_json::from_value(config).unwrap();
        open()
            .register_with_transport(config, Arc::new(mock))
            .await
            .unwrap();

        // Private addresses are no longer allowed.
        let saved = String::from_utf8(store.read("servers").unwrap().unwrap()).unwrap();
        let strict = saved.replace(
            "\"allow_private_urls\":true",
            "\"allow_private_urls\":false",
        );
        assert_ne!(saved, strict);
        store.write("servers", strict.as_bytes()).unwrap();
        let restored = open();
        assert_eq!(restored.counts(), (1, 1));
        let context = RequestContext::default();
        let refused = restored.call_proxied_tool("s", "t", Value::Null, &context);
        assert!(matches!(refused.await, Err(McpError::SsrfBlocked(_))));
    }
}
