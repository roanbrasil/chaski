//! Unified MCP `2026-07-28` Server & Proxy Gateway engine.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use chaski_agents::{
    AgentRegistry, BudgetGuard, MemorySearchQuery, ReserveBudgetRequest, SagaOrchestrator,
    SettleBudgetRequest, StartSagaRequest, TaskManager, UpsertMemoryRequest, VectorMemoryStore,
};
use chaski_auth::{
    Action, AuthzRequest, IngestError, Principal, SecurityManager, ToolDecision,
    ToolEvaluationRequest,
};
use chaski_core::actions::{
    ACTIONS_RESOURCE, ActionError, ActionLedger, BeginAction, RESOLVED_EVENT, VOTE_EVENT,
};
use chaski_core::{
    Broker, CreatePipeRequest, CreateScheduleRequest, Durable, EVALS_AUDIT_STREAM,
    EvalCompareRequest, EventPipeEngine, EventScheduler, ForkRequest, StreamQuery, StreamSummary,
    compare_streams, normalize_namespace, now_ns, query_stream, run_eval_compare,
};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use chaski_schema::SchemaRegistry;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{RwLock, broadcast};
use tracing::warn;
use uuid::Uuid;

use crate::error::{McpError, McpResult};
use crate::guardrails::{GuardrailOutcome, McpGuardrail};
use crate::protocol::{
    JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, MCP_AUDIT_STREAM,
    MCP_COMPAT_PROTOCOL_VERSION, MCP_PROTOCOL_VERSION, McpAuditRecord, McpResource, McpTool,
    RequestContext, ResourceContent, SUPPORTED_PROTOCOL_VERSIONS, ServerDiscoverResult, ServerInfo,
    ToolCallParams, ToolCallResult, complete_result,
};
use crate::proxy::{McpProxy, UpstreamServerConfig, UpstreamServerSummary, UpstreamTransport};
use crate::triggers::{EventsPollParams, WebhookTriggerManager, poll_stream_events};

/// Telemetry snapshot for the MCP gateway.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpGatewayStats {
    /// Total `tools/call` invocations handled.
    pub total_tool_calls: u64,
    /// Invocations forwarded to an upstream MCP server.
    pub proxied_tool_calls: u64,
    /// Invocations denied by allowlist or rate limit.
    pub denied_calls: u64,
    /// Invocations that returned a transport/execution error.
    pub failed_calls: u64,
    /// Number of registered upstream MCP servers.
    pub upstream_servers: usize,
    /// Number of discovered proxied tools across all upstream servers.
    pub proxied_tools: usize,
}

fn server_info() -> ServerInfo {
    ServerInfo {
        name: "chaski-mcp-gateway".to_owned(),
        version: env!("CARGO_PKG_VERSION").to_owned(),
    }
}

/// Native MCP `2026-07-28` Server & Proxy Gateway wired to Chaski's broker subsystems.
#[derive(Debug)]
pub struct McpGateway {
    broker: Arc<Broker>,
    schema_registry: Arc<SchemaRegistry>,
    agent_registry: Arc<AgentRegistry>,
    task_manager: Arc<TaskManager>,
    memory_store: Arc<VectorMemoryStore>,
    sagas: Arc<SagaOrchestrator>,
    scheduler: Arc<EventScheduler>,
    pipes: Arc<EventPipeEngine>,
    budgets: Arc<BudgetGuard>,
    actions: Option<Arc<ActionLedger>>,
    proxy: Arc<McpProxy>,
    security: Option<Arc<SecurityManager>>,
    triggers: Arc<WebhookTriggerManager>,
    guardrails: RwLock<Vec<Arc<dyn McpGuardrail>>>,
    notifications: broadcast::Sender<JsonRpcNotification>,
    total_tool_calls: AtomicU64,
    proxied_tool_calls: AtomicU64,
    denied_calls: AtomicU64,
    failed_calls: AtomicU64,
}

impl McpGateway {
    /// Creates a new [`McpGateway`] connected to the core Chaski subsystems.
    #[must_use]
    pub fn new(
        broker: Arc<Broker>,
        schema_registry: Arc<SchemaRegistry>,
        agent_registry: Arc<AgentRegistry>,
        task_manager: Arc<TaskManager>,
    ) -> Self {
        let proxy = Arc::new(McpProxy::new(Arc::clone(&agent_registry)));
        let triggers = Arc::new(WebhookTriggerManager::new(Arc::clone(&broker)));
        let sagas = Arc::new(SagaOrchestrator::new(Arc::clone(&broker)));
        let scheduler = Arc::new(EventScheduler::new(Arc::clone(&broker)));
        let pipes = Arc::new(EventPipeEngine::new(Arc::clone(&broker)));
        let budgets = Arc::new(BudgetGuard::new(Arc::clone(&broker)));
        let (notifications, _) = broadcast::channel(256);
        Self {
            broker,
            schema_registry,
            agent_registry,
            task_manager,
            memory_store: Arc::new(VectorMemoryStore::new()),
            sagas,
            scheduler,
            pipes,
            budgets,
            actions: None,
            proxy,
            security: None,
            triggers,
            guardrails: RwLock::new(Vec::new()),
            notifications,
            total_tool_calls: AtomicU64::new(0),
            proxied_tool_calls: AtomicU64::new(0),
            denied_calls: AtomicU64::new(0),
            failed_calls: AtomicU64::new(0),
        }
    }

    /// Applies the broker's authorization, tool sandbox and event admission to every request.
    #[must_use]
    pub fn with_security(mut self, security: Arc<SecurityManager>) -> Self {
        self.security = Some(security);
        self
    }

    /// Restores webhook triggers from `durable` and keeps it up to date.
    ///
    /// # Errors
    /// Returns [`McpError::Broker`] if saved triggers cannot be read.
    pub fn with_durable_triggers(mut self, durable: Durable) -> McpResult<Self> {
        self.triggers =
            Arc::new(WebhookTriggerManager::new(Arc::clone(&self.broker)).with_durable(durable)?);
        Ok(self)
    }

    /// Restores upstream MCP servers from `durable` and keeps them up to date.
    ///
    /// # Errors
    /// Returns [`McpError::Broker`] if saved servers cannot be read.
    pub fn with_durable_servers(mut self, durable: Durable) -> McpResult<Self> {
        self.proxy =
            Arc::new(McpProxy::new(Arc::clone(&self.agent_registry)).with_durable(durable)?);
        Ok(self)
    }

    /// Attaches a shared [`VectorMemoryStore`] so MCP memory tools share state with REST APIs.
    #[must_use]
    pub fn with_memory_store(mut self, memory_store: Arc<VectorMemoryStore>) -> Self {
        self.memory_store = memory_store;
        self
    }

    /// Attaches a shared [`BudgetGuard`] so MCP budget tools share state with REST APIs.
    #[must_use]
    pub fn with_budget_guard(mut self, budgets: Arc<BudgetGuard>) -> Self {
        self.budgets = budgets;
        self
    }

    /// Attaches shared workflow engines (`SagaOrchestrator`, `EventScheduler`, `EventPipeEngine`).
    #[must_use]
    pub fn with_workflow_engines(
        mut self,
        sagas: Arc<SagaOrchestrator>,
        scheduler: Arc<EventScheduler>,
        pipes: Arc<EventPipeEngine>,
    ) -> Self {
        self.sagas = sagas;
        self.scheduler = scheduler;
        self.pipes = pipes;
        self
    }

    /// Attaches the [`ActionLedger`] behind the action tools.
    #[must_use]
    pub fn with_actions(mut self, actions: Arc<ActionLedger>) -> Self {
        self.actions = Some(actions);
        self
    }

    /// Returns a handle to the underlying [`McpProxy`].
    #[must_use]
    pub fn proxy(&self) -> &Arc<McpProxy> {
        &self.proxy
    }

    /// Returns a handle to the HMAC-signed [`WebhookTriggerManager`].
    #[must_use]
    pub fn triggers(&self) -> &Arc<WebhookTriggerManager> {
        &self.triggers
    }

    /// Registers a runtime safety guardrail executed before every MCP `tools/call`.
    pub async fn add_guardrail(&self, guardrail: Arc<dyn McpGuardrail>) {
        self.guardrails.write().await.push(guardrail);
    }

    /// Subscribes to live MCP change notifications (`notifications/tools/list_changed`, etc.)
    /// for `subscriptions/listen`.
    #[must_use]
    pub fn subscribe_notifications(&self) -> broadcast::Receiver<JsonRpcNotification> {
        self.notifications.subscribe()
    }

    /// Registers an upstream Streamable HTTP MCP server, bridges its tools into `AgentRegistry`,
    /// and notifies `subscriptions/listen` subscribers.
    ///
    /// # Errors
    /// Returns [`McpError`] on SSRF block, invalid params, or upstream discovery failure.
    pub async fn register_upstream_http(
        &self,
        config: UpstreamServerConfig,
    ) -> McpResult<UpstreamServerSummary> {
        let summary = self.proxy.register_http_server(config).await?;
        let _ = self.notifications.send(JsonRpcNotification::new(
            "notifications/tools/list_changed",
            Some(json!({ "server": summary.name })),
        ));
        Ok(summary)
    }

    /// Registers an upstream MCP server with a custom [`UpstreamTransport`] (e.g. mock).
    ///
    /// # Errors
    /// Returns [`McpError`] on SSRF block, invalid params, or upstream discovery failure.
    pub async fn register_upstream_with_transport(
        &self,
        config: UpstreamServerConfig,
        transport: Arc<dyn UpstreamTransport>,
    ) -> McpResult<UpstreamServerSummary> {
        let summary = self
            .proxy
            .register_with_transport(config, transport)
            .await?;
        let _ = self.notifications.send(JsonRpcNotification::new(
            "notifications/tools/list_changed",
            Some(json!({ "server": summary.name })),
        ));
        Ok(summary)
    }

    /// Unregisters an upstream MCP server and emits a tools list changed notification.
    ///
    /// # Errors
    /// Fails if the change cannot be saved.
    pub async fn unregister_upstream(&self, name: &str) -> McpResult<bool> {
        let removed = self.proxy.unregister_server(name).await?;
        if removed {
            let _ = self.notifications.send(JsonRpcNotification::new(
                "notifications/tools/list_changed",
                Some(json!({ "server": name, "removed": true })),
            ));
        }
        Ok(removed)
    }

    /// Lists all registered upstream MCP servers (secrets redacted).
    #[must_use]
    pub fn list_upstreams(&self) -> Vec<UpstreamServerSummary> {
        self.proxy.list_servers()
    }

    /// Returns a snapshot of MCP gateway metrics.
    #[must_use]
    pub fn stats(&self) -> McpGatewayStats {
        let (upstream_servers, proxied_tools) = self.proxy.counts();
        McpGatewayStats {
            total_tool_calls: self.total_tool_calls.load(Ordering::Relaxed),
            proxied_tool_calls: self.proxied_tool_calls.load(Ordering::Relaxed),
            denied_calls: self.denied_calls.load(Ordering::Relaxed),
            failed_calls: self.failed_calls.load(Ordering::Relaxed),
            upstream_servers,
            proxied_tools,
        }
    }

    /// Dispatches a JSON-RPC 2.0 MCP request (`2026-07-28` + `2025-11-25` compat).
    pub async fn handle_rpc(
        &self,
        mut ctx: RequestContext,
        req: JsonRpcRequest,
    ) -> JsonRpcResponse {
        ctx.apply_meta(req.params.as_ref());
        let id = req.id.clone();

        let result = match req.method.as_str() {
            "server/discover" => {
                Ok(serde_json::to_value(Self::server_discover()).unwrap_or(Value::Null))
            }
            "initialize" => Ok(Self::compat_initialize()),
            "notifications/initialized" | "ping" => Ok(json!({})),
            _ if self.is_refused(&ctx) => {
                Err(McpError::Forbidden("credential required".to_owned()))
            }
            "tools/list" => Ok(self.handle_tools_list(&ctx)),
            "tools/call" => self.handle_tools_call(&ctx, req.params).await,
            "resources/list" => self.handle_resources_list(&ctx).await,
            "resources/read" => self.handle_resources_read(&ctx, req.params).await,
            "tasks/get" => self.handle_tasks_get(&ctx, req.params).await,
            "tasks/list" => self.handle_tasks_list(&ctx, req.params).await,
            "events/poll" => self.handle_events_poll(&ctx, req.params).await,
            other => Err(McpError::MethodNotFound(other.to_owned())),
        };

        match result {
            Ok(mut val) => {
                if ctx.protocol_version == MCP_PROTOCOL_VERSION && req.method != "initialize" {
                    complete_result(&req.method, &mut val, &server_info());
                }
                JsonRpcResponse::ok(id, val)
            }
            Err(err) => JsonRpcResponse::err(id, err.jsonrpc_code(), err.to_string()),
        }
    }

    /// Returns the MCP `2026-07-28` `server/discover` payload.
    #[must_use]
    pub fn server_discover() -> ServerDiscoverResult {
        ServerDiscoverResult {
            supported_versions: SUPPORTED_PROTOCOL_VERSIONS.map(str::to_owned).to_vec(),
            server_info: server_info(),
            capabilities: json!({
                "tools": { "listChanged": true },
                "resources": {},
                "extensions": {
                    "io.modelcontextprotocol/tasks": {
                        "list": true,
                        "get": true
                    },
                    "io.modelcontextprotocol/triggers": {
                        "poll": true,
                        "webhooks": true
                    }
                }
            }),
        }
    }

    /// `2025-11-25` compatibility shim for legacy MCP clients calling `initialize`.
    fn compat_initialize() -> Value {
        json!({
            "protocolVersion": MCP_COMPAT_PROTOCOL_VERSION,
            "serverInfo": {
                "name": "chaski-mcp-gateway",
                "version": env!("CARGO_PKG_VERSION")
            },
            "capabilities": {
                "tools": { "listChanged": true },
                "resources": {}
            }
        })
    }

    /// Built-in Chaski broker tools exposed to every MCP client.
    #[must_use]
    #[allow(clippy::too_many_lines)]
    pub fn builtin_tools() -> Vec<McpTool> {
        vec![
            make_tool(
                "chaski_publish",
                "Publish a CloudEvents v1.0.2 event to a Chaski stream (enforces Schema Registry validation).",
                json!({
                    "type": "object",
                    "required": ["stream", "event_type", "payload"],
                    "properties": {
                        "namespace": { "type": "string", "default": "default" },
                        "stream": { "type": "string" },
                        "event_type": { "type": "string" },
                        "partition_key": { "type": "string" },
                        "causation_id": { "type": "string", "description": "ID of the event that this one answers or follows from." },
                        "correlation_id": { "type": "string" },
                        "payload": {}
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_request",
                "Send a synchronous request-reply event to a Chaski stream and await the reply.",
                json!({
                    "type": "object",
                    "required": ["stream", "event_type", "payload"],
                    "properties": {
                        "namespace": { "type": "string", "default": "default" },
                        "stream": { "type": "string" },
                        "event_type": { "type": "string" },
                        "payload": {},
                        "timeout_ms": { "type": "integer", "default": 5000 }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_task_status",
                "Get the current state and artifacts of an A2A-aligned Chaski task by task_id, or list tasks.",
                json!({
                    "type": "object",
                    "properties": {
                        "task_id": { "type": "string" },
                        "namespace": { "type": "string" }
                    }
                }),
                true,
            ),
            make_tool(
                "chaski_list_agents",
                "List registered agents and their capabilities (including federated MCP proxy servers).",
                json!({
                    "type": "object",
                    "properties": {
                        "namespace": { "type": "string" },
                        "capability": { "type": "string" }
                    }
                }),
                true,
            ),
            make_tool(
                "chaski_get_schema",
                "Fetch the latest registered schema contract and PII metadata for a subject.",
                json!({
                    "type": "object",
                    "required": ["subject"],
                    "properties": {
                        "subject": { "type": "string" }
                    }
                }),
                true,
            ),
            make_tool(
                "chaski_list_streams",
                "List streams in the Chaski broker with message counts and byte sizes.",
                json!({
                    "type": "object",
                    "properties": {
                        "namespace": { "type": "string" }
                    }
                }),
                true,
            ),
            make_tool(
                "chaski_memory_upsert",
                "Store or update a long-term semantic memory entry for an agent/session with optional tags and TTL.",
                json!({
                    "type": "object",
                    "required": ["content"],
                    "properties": {
                        "id": { "type": "string" },
                        "namespace": { "type": "string" },
                        "agent_id": { "type": "string" },
                        "session_id": { "type": "string" },
                        "content": { "type": "string" },
                        "tags": { "type": "array", "items": { "type": "string" } },
                        "ttl_ms": { "type": "integer" }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_memory_search",
                "Recall long-term agent memories using hybrid cosine-similarity semantic search and tag filters.",
                json!({
                    "type": "object",
                    "required": ["query"],
                    "properties": {
                        "namespace": { "type": "string" },
                        "agent_id": { "type": "string" },
                        "session_id": { "type": "string" },
                        "query": { "type": "string" },
                        "required_tags": { "type": "array", "items": { "type": "string" } },
                        "top_k": { "type": "integer" },
                        "min_similarity": { "type": "number" }
                    }
                }),
                true,
            ),
            make_tool(
                "chaski_query_stream",
                "Query events in a Chaski stream using envelope filters, dotted JSON payload predicates, and optional group_by aggregations. Each returned event includes its immutable original schema_id (0 if schemaless) for replay decoding via GET /schemas/ids/{id}.",
                json!({
                    "type": "object",
                    "required": ["stream"],
                    "properties": {
                        "namespace": { "type": "string" },
                        "stream": { "type": "string" },
                        "event_type": { "type": "string" },
                        "sender": { "type": "string" },
                        "task_id": { "type": "string" },
                        "correlation_id": { "type": "string" },
                        "filters": { "type": "array" },
                        "group_by": { "type": "string" },
                        "limit": { "type": "integer" }
                    }
                }),
                true,
            ),
            make_tool(
                "chaski_fork_stream",
                "Fork a stream to try something on a private copy of its history. Publish to the fork, compare, then promote it or let it expire.",
                json!({
                    "type": "object",
                    "required": ["stream", "name"],
                    "properties": {
                        "namespace": { "type": "string", "default": "default" },
                        "stream": { "type": "string" },
                        "name": { "type": "string", "description": "Name of the fork" },
                        "at_sequence": { "type": "integer", "minimum": 1, "description": "Last event to inherit; all by default" },
                        "ttl_seconds": { "type": "integer", "minimum": 0, "default": 3600, "description": "Delete the fork after this time; 0 keeps it" }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_promote_fork",
                "Append the events of a fork to its source stream. Fails without changes if the source has newer events.",
                json!({
                    "type": "object",
                    "required": ["fork"],
                    "properties": {
                        "namespace": { "type": "string", "default": "default" },
                        "fork": { "type": "string" }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_action_begin",
                "Ask before running an action with external effects, such as a payment or an e-mail. Follow 'decision': execute (run it, then call chaski_action_finish with the token), wait, use_result (it already happened), or check (its outcome is unknown: look in the external system and call chaski_action_resolve; do not run it), await_votes (others must approve first, ask again later), or rejected (do not run it).",
                json!({
                    "type": "object",
                    "required": ["action_id", "tool"],
                    "properties": {
                        "namespace": { "type": "string", "default": "default" },
                        "action_id": { "type": "string", "description": "Names the business action, the same in every retry, e.g. refund-order-1042" },
                        "tool": { "type": "string", "description": "Operation, e.g. payments.refund" },
                        "arguments": { "type": "object" },
                        "lease_seconds": { "type": "integer", "minimum": 1, "maximum": 86400, "default": 60 },
                        "idempotent": { "type": "boolean", "default": false, "description": "Only true if the external system itself ignores a repeated action_id" },
                        "approvals": { "type": "integer", "minimum": 0, "maximum": 16, "default": 0, "description": "Approvals by others needed first. The operator can demand more" }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_action_finish",
                "Report the outcome of an action you were told to execute. If you do not know whether it happened, do not call this.",
                json!({
                    "type": "object",
                    "required": ["action_id", "token", "happened"],
                    "properties": {
                        "namespace": { "type": "string", "default": "default" },
                        "action_id": { "type": "string" },
                        "token": { "type": "string" },
                        "happened": { "type": "boolean", "description": "false only if it certainly did not happen" },
                        "result": { "description": "Result to give to later callers" }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_action_resolve",
                "Settle an action whose outcome is unknown, after checking the external system.",
                json!({
                    "type": "object",
                    "required": ["action_id", "happened"],
                    "properties": {
                        "namespace": { "type": "string", "default": "default" },
                        "action_id": { "type": "string" },
                        "happened": { "type": "boolean" },
                        "result": { "description": "What the check found" }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_action_vote",
                "Vote on an action that waits for approval. Read its tool and arguments first. One vote against it rejects it. You cannot vote on your own request.",
                json!({
                    "type": "object",
                    "required": ["action_id", "approve"],
                    "properties": {
                        "namespace": { "type": "string", "default": "default" },
                        "action_id": { "type": "string" },
                        "approve": { "type": "boolean" },
                        "reason": { "type": "string" }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_saga_start",
                "Start an event-sourced Saga workflow with ordered steps and optional reverse compensations (_sys.sagas).",
                json!({
                    "type": "object",
                    "required": ["name", "steps"],
                    "properties": {
                        "id": { "type": "string" },
                        "namespace": { "type": "string" },
                        "name": { "type": "string" },
                        "steps": { "type": "array" }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_saga_get",
                "Inspect the current state, steps, and pending compensations of a Saga by ID.",
                json!({
                    "type": "object",
                    "required": ["saga_id"],
                    "properties": { "saga_id": { "type": "string" } }
                }),
                true,
            ),
            make_tool(
                "chaski_schedule_create",
                "Create a recurring CloudEvent schedule (@every or cron) audited to _sys.timers.",
                json!({
                    "type": "object",
                    "required": ["stream", "event_type"],
                    "properties": {
                        "id": { "type": "string" },
                        "namespace": { "type": "string" },
                        "stream": { "type": "string" },
                        "event_type": { "type": "string" },
                        "cron": { "type": "string" },
                        "interval_ms": { "type": "integer" },
                        "max_runs": { "type": "integer" }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_schedule_list",
                "List recurring event schedules in a namespace.",
                json!({
                    "type": "object",
                    "properties": { "namespace": { "type": "string" } }
                }),
                true,
            ),
            make_tool(
                "chaski_pipe_create",
                "Create a declarative stream-to-stream Event Pipe with optional event_type/JSON filters.",
                json!({
                    "type": "object",
                    "required": ["source_stream", "target_stream"],
                    "properties": {
                        "id": { "type": "string" },
                        "namespace": { "type": "string" },
                        "source_stream": { "type": "string" },
                        "target_stream": { "type": "string" },
                        "event_type_filter": { "type": "string" },
                        "override_event_type": { "type": "string" }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_pipe_list",
                "List declarative Event Pipes and their live forwarded counts.",
                json!({
                    "type": "object",
                    "properties": { "namespace": { "type": "string" } }
                }),
                true,
            ),
            make_tool(
                "chaski_eval_compare",
                "Run a baseline-vs-candidate semantic drift evaluation and release gate (persisted to _sys.evals).",
                json!({
                    "type": "object",
                    "required": ["baseline_stream", "candidate_stream"],
                    "properties": {
                        "namespace": { "type": "string" },
                        "name": { "type": "string" },
                        "baseline_stream": { "type": "string" },
                        "candidate_stream": { "type": "string" },
                        "event_type": { "type": "string" },
                        "ignore_fields": { "type": "array", "items": { "type": "string" } },
                        "min_pass_rate": { "type": "number" }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_budget_reserve",
                "Atomically reserve estimated USD/tokens against a two-phase BudgetGuard before fan-out calls.",
                json!({
                    "type": "object",
                    "required": ["budget_id"],
                    "properties": {
                        "budget_id": { "type": "string" },
                        "reservation_id": { "type": "string" },
                        "estimated_usd": { "type": "number" },
                        "estimated_tokens": { "type": "integer" },
                        "ttl_ms": { "type": "integer" }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_budget_settle",
                "Settle an active budget reservation with actual observed USD and token usage.",
                json!({
                    "type": "object",
                    "required": ["budget_id", "reservation_id"],
                    "properties": {
                        "budget_id": { "type": "string" },
                        "reservation_id": { "type": "string" },
                        "actual_usd": { "type": "number" },
                        "actual_tokens": { "type": "integer" }
                    }
                }),
                false,
            ),
            make_tool(
                "chaski_budget_release",
                "Release an unused budget reservation back to the available pool.",
                json!({
                    "type": "object",
                    "required": ["budget_id", "reservation_id"],
                    "properties": {
                        "budget_id": { "type": "string" },
                        "reservation_id": { "type": "string" }
                    }
                }),
                false,
            ),
        ]
    }

    /// Whether enforcement is on and the caller proved no identity.
    fn is_refused(&self, ctx: &RequestContext) -> bool {
        ctx.principal.is_none() && self.enforcing().is_some()
    }

    fn enforcing(&self) -> Option<&SecurityManager> {
        self.security.as_deref().filter(|s| s.is_enforcing())
    }

    async fn authorize(
        &self,
        ctx: &RequestContext,
        action: Action,
        ns: &str,
        stream: &str,
    ) -> McpResult<()> {
        let Some(security) = self.enforcing() else {
            return Ok(());
        };
        let principal = proven(ctx)?;
        let req = AuthzRequest {
            action,
            namespace: &normalize_namespace(ns),
            stream,
            event_type: "",
        };
        security
            .authorize_quietly(principal, &req)
            .await
            .map_err(|e| McpError::Forbidden(e.to_string()))
    }

    async fn authorize_agents(&self, ctx: &RequestContext, ns: &str) -> McpResult<()> {
        self.authorize(ctx, Action::ManageAgents, ns, "agents")
            .await
    }

    async fn authorize_read(&self, ctx: &RequestContext, ns: &str, stream: &str) -> McpResult<()> {
        let Some(security) = self.enforcing() else {
            return Ok(());
        };
        security
            .authorize_stream_read(proven(ctx)?, &normalize_namespace(ns), stream)
            .await
            .map_err(|e| McpError::Forbidden(e.to_string()))
    }

    /// Whether listings may mention objects of `ns`.
    fn can_see(&self, ctx: &RequestContext, ns: &str) -> bool {
        self.enforcing().is_none()
            || ctx
                .principal
                .as_ref()
                .is_some_and(|p| p.allows_namespace(&normalize_namespace(ns)))
    }

    /// Whether listings may mention `stream` or objects that carry its events.
    async fn can_see_stream(&self, ctx: &RequestContext, ns: &str, stream: &str) -> bool {
        self.is_allowed(ctx, Action::Subscribe, ns, stream).await
    }

    /// Checks a permission without recording a refusal: the caller asked for a list, not for
    /// each object in it.
    async fn is_allowed(
        &self,
        ctx: &RequestContext,
        action: Action,
        ns: &str,
        stream: &str,
    ) -> bool {
        let Some(security) = self.enforcing() else {
            return true;
        };
        let Some(principal) = &ctx.principal else {
            return false;
        };
        let req = AuthzRequest {
            action,
            namespace: &normalize_namespace(ns),
            stream,
            event_type: "",
        };
        security.is_permitted(principal, &req).await
    }

    async fn visible_streams(
        &self,
        ctx: &RequestContext,
        ns: &str,
    ) -> McpResult<Vec<StreamSummary>> {
        let mut visible = Vec::new();
        for info in self.broker.list_streams(ns).await? {
            let config = &info.meta.config;
            if self
                .can_see_stream(ctx, &config.namespace, &config.name)
                .await
            {
                visible.push(info);
            }
        }
        Ok(visible)
    }

    /// Schema subjects are `<namespace>/<stream>-value`, or have no namespace when shared.
    fn can_see_subject(&self, ctx: &RequestContext, subject: &str) -> bool {
        subject
            .split_once('/')
            .is_none_or(|(ns, _)| self.can_see(ctx, ns))
    }

    /// Applies the same admission controls as every other publish path.
    async fn admit(
        &self,
        ctx: &RequestContext,
        ns: &str,
        stream: &str,
        env: &mut CloudEventEnvelope,
    ) -> McpResult<()> {
        let Some(security) = &self.security else {
            return Ok(());
        };
        let anonymous = Principal::anonymous();
        let principal = if security.is_enforcing() {
            proven(ctx)?
        } else {
            ctx.principal.as_ref().unwrap_or(&anonymous)
        };
        security
            .admit_event(principal, &normalize_namespace(ns), stream, env, true)
            .await
            .map_err(|err| match err {
                IngestError::Unprotected(msg) => McpError::InvalidParams(msg),
                other => McpError::Forbidden(other.to_string()),
            })
    }

    /// Evaluates the tool sandbox. Runs for every caller: one that omits its agent ID is matched
    /// by every policy instead of by none.
    pub async fn evaluate_sandbox(
        &self,
        ctx: &RequestContext,
        tool_name: &str,
        arguments: &Value,
    ) -> ToolDecision {
        let Some(security) = &self.security else {
            return ToolDecision::Allow;
        };
        security
            .evaluate_tool_call(&ToolEvaluationRequest {
                agent_id: ctx.agent_id.clone(),
                tool_name: tool_name.to_owned(),
                arguments: arguments.clone(),
                stream: arguments
                    .get("stream")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                estimated_cost_usd: arguments
                    .get("estimated_cost_usd")
                    .or_else(|| arguments.get("amount_usd"))
                    .and_then(Value::as_f64),
            })
            .await
    }

    fn handle_tools_list(&self, ctx: &RequestContext) -> Value {
        let mut tools = Self::builtin_tools();
        let proxied = self
            .proxy
            .list_proxied_tools_for(&ctx.agent_id, |ns| self.can_see(ctx, ns));
        tools.extend(proxied);
        json!({ "tools": tools })
    }

    async fn handle_tools_call(
        &self,
        ctx: &RequestContext,
        params: Option<Value>,
    ) -> McpResult<Value> {
        let params = params
            .ok_or_else(|| McpError::InvalidParams("missing tools/call params".to_owned()))?;
        let obj = params
            .as_object()
            .ok_or_else(|| McpError::InvalidParams("tools/call params must be an object".into()))?;
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.len() <= 256)
            .ok_or_else(|| McpError::InvalidParams("invalid or missing tool name".to_owned()))?
            .to_owned();
        let arguments = obj.get("arguments").cloned().unwrap_or_else(|| json!({}));
        let mut call = ToolCallParams { name, arguments };

        let started = Instant::now();
        self.total_tool_calls.fetch_add(1, Ordering::Relaxed);
        let args_sha256 = sha256_hex(&call.arguments);

        // Execute cross-gateway safety guardrails (prompt injection / PII masking).
        let guardrails = self.guardrails.read().await.clone();
        for g in guardrails {
            match g.inspect(&call.name, &call.arguments) {
                GuardrailOutcome::Allow => {}
                GuardrailOutcome::Sanitized { arguments, .. } => {
                    call.arguments = arguments;
                }
                GuardrailOutcome::Block { reason } => {
                    self.denied_calls.fetch_add(1, Ordering::Relaxed);
                    let latency_ms =
                        u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    let audit = McpAuditRecord {
                        tool_name: call.name.clone(),
                        upstream_server: "guardrail".to_owned(),
                        agent_id: ctx.agent_id.clone(),
                        namespace: normalize_namespace(&ctx.namespace),
                        task_id: ctx.task_id.clone(),
                        traceparent: ctx.traceparent.clone(),
                        protocol_version: ctx.protocol_version.clone(),
                        status: "denied".to_owned(),
                        latency_ms,
                        args_sha256,
                        error: Some(reason.clone()),
                        timestamp_ns: now_ns(),
                    };
                    self.emit_audit_event(&audit).await;
                    return Err(McpError::Forbidden(format!(
                        "blocked by guardrail '{}': {reason}",
                        g.name()
                    )));
                }
            }
        }

        let (upstream_server, outcome) = if let Some((server, tool)) = call.name.split_once("__") {
            self.proxied_tool_calls.fetch_add(1, Ordering::Relaxed);
            let res = self.call_proxied(ctx, server, tool, call.arguments).await;
            (server.to_owned(), res)
        } else {
            let res = self
                .execute_builtin_tool(ctx, &call.name, call.arguments)
                .await;
            ("builtin".to_owned(), res)
        };

        let latency_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let (status, error_msg) = match &outcome {
            Ok(res) if res.is_error => ("tool_error", None),
            Ok(_) => ("ok", None),
            Err(McpError::Forbidden(m)) => {
                self.denied_calls.fetch_add(1, Ordering::Relaxed);
                ("denied", Some(m.clone()))
            }
            Err(McpError::RateLimited(m)) => {
                self.denied_calls.fetch_add(1, Ordering::Relaxed);
                ("rate_limited", Some(m.clone()))
            }
            Err(e) => {
                self.failed_calls.fetch_add(1, Ordering::Relaxed);
                ("error", Some(e.to_string()))
            }
        };

        let audit = McpAuditRecord {
            tool_name: call.name.clone(),
            upstream_server,
            agent_id: ctx.agent_id.clone(),
            namespace: normalize_namespace(&ctx.namespace),
            task_id: ctx.task_id.clone(),
            traceparent: ctx.traceparent.clone(),
            protocol_version: ctx.protocol_version.clone(),
            status: status.to_owned(),
            latency_ms,
            args_sha256,
            error: error_msg,
            timestamp_ns: now_ns(),
        };
        self.emit_audit_event(&audit).await;

        let tool_result = outcome?;
        Ok(serde_json::to_value(tool_result)?)
    }

    async fn call_proxied(
        &self,
        ctx: &RequestContext,
        server: &str,
        tool: &str,
        arguments: Value,
    ) -> McpResult<ToolCallResult> {
        if let Some(ns) = self.proxy.server_namespace(server) {
            self.authorize_agents(ctx, &ns).await?;
        }
        self.proxy
            .call_proxied_tool(server, tool, arguments, ctx)
            .await
    }

    async fn execute_builtin_tool(
        &self,
        ctx: &RequestContext,
        name: &str,
        args: Value,
    ) -> McpResult<ToolCallResult> {
        match name {
            "chaski_publish" => self.tool_publish(ctx, &args).await,
            "chaski_request" => self.tool_request(ctx, &args).await,
            "chaski_task_status" => self.tool_task_status(ctx, &args).await,
            "chaski_list_agents" => self.tool_list_agents(ctx, &args).await,
            "chaski_get_schema" => self.tool_get_schema(ctx, &args),
            "chaski_list_streams" => self.tool_list_streams(ctx, &args).await,
            "chaski_memory_upsert" => self.tool_memory_upsert(ctx, &args).await,
            "chaski_memory_search" => self.tool_memory_search(ctx, &args).await,
            "chaski_query_stream" => self.tool_query_stream(ctx, &args).await,
            "chaski_fork_stream" => self.tool_fork_stream(ctx, &args).await,
            "chaski_promote_fork" => self.tool_promote_fork(ctx, &args).await,
            "chaski_action_begin" => self.tool_action_begin(ctx, &args).await,
            "chaski_action_finish" => self.tool_action_finish(ctx, &args).await,
            "chaski_action_resolve" => self.tool_action_resolve(ctx, &args).await,
            "chaski_action_vote" => self.tool_action_vote(ctx, &args).await,
            "chaski_saga_start" => self.tool_saga_start(ctx, &args).await,
            "chaski_saga_get" => self.tool_saga_get(ctx, &args).await,
            "chaski_schedule_create" => self.tool_schedule_create(ctx, &args).await,
            "chaski_schedule_list" => self.tool_schedule_list(ctx, &args).await,
            "chaski_pipe_create" => self.tool_pipe_create(ctx, &args).await,
            "chaski_pipe_list" => self.tool_pipe_list(ctx, &args).await,
            "chaski_eval_compare" => self.tool_eval_compare(ctx, &args).await,
            "chaski_budget_reserve" => self.tool_budget_reserve(ctx, &args).await,
            "chaski_budget_settle" => self.tool_budget_settle(ctx, &args).await,
            "chaski_budget_release" => self.tool_budget_release(ctx, &args).await,
            other => Err(McpError::NotFound(format!("unknown MCP tool '{other}'"))),
        }
    }

    async fn tool_publish(&self, ctx: &RequestContext, args: &Value) -> McpResult<ToolCallResult> {
        let ns = args
            .get("namespace")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(if ctx.namespace.is_empty() {
                "default"
            } else {
                &ctx.namespace
            });
        let stream = args
            .get("stream")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| McpError::InvalidParams("missing 'stream'".to_owned()))?;
        let event_type = args
            .get("event_type")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| McpError::InvalidParams("missing 'event_type'".to_owned()))?;
        let payload = args
            .get("payload")
            .ok_or_else(|| McpError::InvalidParams("missing 'payload'".to_owned()))?;
        let text = |name: &str| {
            let given = args.get(name).and_then(Value::as_str);
            given.unwrap_or_default().to_owned()
        };
        let partition_key = text("partition_key");

        let payload_bytes = serde_json::to_vec(payload)?;
        let mut env = CloudEventEnvelope {
            id: Uuid::now_v7().to_string(),
            source: if ctx.agent_id.is_empty() {
                "mcp://client".to_owned()
            } else {
                format!("agent://{}", ctx.agent_id)
            },
            specversion: "1.0".to_owned(),
            event_type: event_type.to_owned(),
            datacontenttype: "application/json".to_owned(),
            payload: payload_bytes.into(),
            partition_key,
            causation_id: text("causation_id"),
            correlation_id: text("correlation_id"),
            sender: ctx.agent_id.clone(),
            task_id: ctx.task_id.clone(),
            traceparent: ctx.traceparent.clone(),
            ..CloudEventEnvelope::default()
        };

        self.admit(ctx, ns, stream, &mut env).await?;
        let outcome = self.broker.publish(ns, stream, env).await?;
        Ok(ToolCallResult::ok_json(json!({
            "message_id": outcome.message_id,
            "partition": outcome.partition,
            "sequence": outcome.sequence,
            "timestamp_ns": outcome.timestamp_ns,
            "deduplicated": outcome.deduplicated
        })))
    }

    async fn tool_request(&self, ctx: &RequestContext, args: &Value) -> McpResult<ToolCallResult> {
        let ns = args
            .get("namespace")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(if ctx.namespace.is_empty() {
                "default"
            } else {
                &ctx.namespace
            });
        let stream = args
            .get("stream")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| McpError::InvalidParams("missing 'stream'".to_owned()))?;
        let event_type = args
            .get("event_type")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| McpError::InvalidParams("missing 'event_type'".to_owned()))?;
        let payload = args
            .get("payload")
            .ok_or_else(|| McpError::InvalidParams("missing 'payload'".to_owned()))?;
        let timeout_ms = args
            .get("timeout_ms")
            .and_then(Value::as_u64)
            .unwrap_or(5_000);

        let payload_bytes = serde_json::to_vec(payload)?;
        let mut env = CloudEventEnvelope {
            id: Uuid::now_v7().to_string(),
            source: if ctx.agent_id.is_empty() {
                "mcp://client".to_owned()
            } else {
                format!("agent://{}", ctx.agent_id)
            },
            specversion: "1.0".to_owned(),
            event_type: event_type.to_owned(),
            datacontenttype: "application/json".to_owned(),
            payload: payload_bytes.into(),
            sender: ctx.agent_id.clone(),
            task_id: ctx.task_id.clone(),
            traceparent: ctx.traceparent.clone(),
            ..CloudEventEnvelope::default()
        };

        self.admit(ctx, ns, stream, &mut env).await?;
        let reply = self.broker.request(ns, stream, env, timeout_ms).await?;
        let reply_payload: Value = serde_json::from_slice(&reply.payload).unwrap_or_else(|_| {
            Value::String(String::from_utf8_lossy(&reply.payload).into_owned())
        });

        Ok(ToolCallResult::ok_json(json!({
            "reply_id": reply.id,
            "type": reply.event_type,
            "correlation_id": reply.correlation_id,
            "payload": reply_payload
        })))
    }

    async fn tool_task_status(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        if let Some(task_id) = args
            .get("task_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            let task = self
                .task_manager
                .get_task(task_id)
                .await
                .ok_or_else(|| McpError::NotFound(format!("task '{task_id}'")))?;
            self.authorize_agents(ctx, &task.namespace).await?;
            return Ok(ToolCallResult::ok_json(serde_json::to_value(task)?));
        }

        let ns = args
            .get("namespace")
            .and_then(Value::as_str)
            .unwrap_or(&ctx.namespace);
        self.authorize_agents(ctx, ns).await?;
        let mut tasks = self.task_manager.list_tasks(ns).await;
        tasks.retain(|t| self.can_see(ctx, &t.namespace));
        Ok(ToolCallResult::ok_json(json!({ "tasks": tasks })))
    }

    async fn tool_list_agents(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let ns = args
            .get("namespace")
            .and_then(Value::as_str)
            .unwrap_or(&ctx.namespace);
        let capability_filter = args.get("capability").and_then(Value::as_str);

        self.authorize_agents(ctx, ns).await?;
        let mut agents = self.agent_registry.list(ns);
        agents.retain(|a| self.can_see(ctx, &a.namespace));
        if let Some(cap) = capability_filter {
            agents.retain(|a| a.capabilities.iter().any(|c| c.name == cap));
        }
        Ok(ToolCallResult::ok_json(json!({ "agents": agents })))
    }

    fn tool_get_schema(&self, ctx: &RequestContext, args: &Value) -> McpResult<ToolCallResult> {
        let subject = args
            .get("subject")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| McpError::InvalidParams("missing 'subject'".to_owned()))?;
        if !self.can_see_subject(ctx, subject) {
            return Err(McpError::Forbidden(format!("schema subject '{subject}'")));
        }
        let schema = self.schema_registry.get_latest(subject)?;
        Ok(ToolCallResult::ok_json(serde_json::to_value(schema)?))
    }

    async fn tool_list_streams(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let ns = args.get("namespace").and_then(Value::as_str).unwrap_or("");
        let streams = self.visible_streams(ctx, ns).await?;
        let items: Vec<Value> = streams
            .into_iter()
            .map(|s| {
                json!({
                    "namespace": s.meta.config.namespace,
                    "name": s.meta.config.name,
                    "partitions": s.meta.config.partitions,
                    "schemaless": s.meta.config.schemaless,
                    "total_messages": s.total_messages,
                    "total_bytes": s.total_bytes
                })
            })
            .collect();
        Ok(ToolCallResult::ok_json(json!({ "streams": items })))
    }

    /// The only agent whose memories the caller may use, or `None` if it may use all of them.
    /// Administrators may, and so may everyone on a broker without enforcement.
    fn memory_owner<'a>(
        &self,
        ctx: &'a RequestContext,
        claimed: Option<&str>,
    ) -> McpResult<Option<&'a str>> {
        if self.enforcing().is_none() || proven(ctx)?.has_role("admin") {
            return Ok(None);
        }
        if claimed.is_some_and(|agent| !agent.is_empty() && agent != ctx.agent_id) {
            return Err(McpError::Forbidden(format!(
                "agent '{}' can use only its own memories",
                ctx.agent_id
            )));
        }
        Ok(Some(&ctx.agent_id))
    }

    async fn tool_memory_upsert(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let mut req: UpsertMemoryRequest = serde_json::from_value(args.clone())
            .map_err(|e| McpError::InvalidParams(format!("invalid memory upsert params: {e}")))?;
        if req.namespace.is_empty() {
            req.namespace = normalize_namespace(&ctx.namespace);
        }
        if req.agent_id.is_empty() {
            req.agent_id = if ctx.agent_id.is_empty() {
                "mcp-client".to_owned()
            } else {
                ctx.agent_id.clone()
            };
        }
        if req.content.trim().is_empty() {
            return Err(McpError::InvalidParams("missing 'content'".to_owned()));
        }
        self.authorize_agents(ctx, &req.namespace).await?;
        self.memory_owner(ctx, Some(&req.agent_id))?;
        let entry = self.memory_store.upsert(req).await?;
        Ok(ToolCallResult::ok_json(serde_json::to_value(entry)?))
    }

    async fn tool_memory_search(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let mut query: MemorySearchQuery = serde_json::from_value(args.clone())
            .map_err(|e| McpError::InvalidParams(format!("invalid memory search params: {e}")))?;
        if query.namespace.is_empty() {
            query.namespace = normalize_namespace(&ctx.namespace);
        }
        self.authorize_agents(ctx, &query.namespace).await?;
        if let Some(owner) = self.memory_owner(ctx, query.agent_id.as_deref())? {
            query.agent_id = Some(owner.to_owned());
        }
        let hits = self.memory_store.search(&query, now_ns());
        Ok(ToolCallResult::ok_json(json!({
            "query": query.query,
            "count": hits.len(),
            "hits": hits
        })))
    }

    async fn tool_query_stream(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let ns = args
            .get("namespace")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(if ctx.namespace.is_empty() {
                "default"
            } else {
                &ctx.namespace
            });
        let stream = args
            .get("stream")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| McpError::InvalidParams("missing 'stream'".to_owned()))?;
        let query: StreamQuery = serde_json::from_value(args.clone())
            .map_err(|e| McpError::InvalidParams(format!("invalid stream query params: {e}")))?;
        self.authorize_read(ctx, ns, stream).await?;
        let res = query_stream(&self.broker, ns, stream, &query).await?;
        Ok(ToolCallResult::ok_json(serde_json::to_value(res)?))
    }

    async fn tool_fork_stream(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let ns = namespace_arg(ctx, args);
        let stream = required_arg(args, "stream")?;
        let name = required_arg(args, "name")?;
        self.authorize_read(ctx, &ns, stream).await?;
        self.authorize(ctx, Action::CreateStream, &ns, name).await?;
        let ttl = args
            .get("ttl_seconds")
            .map_or(Some(3600), Value::as_u64)
            .and_then(|ttl| u32::try_from(ttl).ok())
            .ok_or_else(|| McpError::InvalidParams("invalid 'ttl_seconds'".to_owned()))?;
        let at_sequence = match args.get("at_sequence") {
            None | Some(Value::Null) => None,
            Some(at) => Some(
                at.as_u64()
                    .ok_or_else(|| McpError::InvalidParams("invalid 'at_sequence'".to_owned()))?,
            ),
        };
        let request = ForkRequest {
            name: name.to_owned(),
            at_sequence,
            ttl_seconds: ttl,
        };
        let fork = self.broker.fork_stream(&ns, stream, request).await?;
        Ok(ToolCallResult::ok_json(json!({
            "name": fork.meta.config.name,
            "total_messages": fork.total_messages,
            "fork": fork.meta.fork,
        })))
    }

    async fn tool_promote_fork(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let ns = namespace_arg(ctx, args);
        let name = required_arg(args, "fork")?;
        self.authorize_read(ctx, &ns, name).await?;
        let changes = self.broker.fork_changes(&ns, name).await?;
        let source = changes.source.clone();
        for event_type in &changes.event_types {
            self.authorize_event(ctx, &source.namespace, &source.name, event_type)
                .await?;
        }
        let done = self.broker.promote_fork(&ns, name, changes).await?;
        Ok(ToolCallResult::ok_json(json!({
            "source": source,
            "promoted": done.promoted,
            "already_present": done.already_present,
        })))
    }

    async fn authorize_event(
        &self,
        ctx: &RequestContext,
        namespace: &str,
        stream: &str,
        event_type: &str,
    ) -> McpResult<()> {
        let Some(security) = self.enforcing() else {
            return Ok(());
        };
        let request = AuthzRequest {
            action: Action::Publish,
            namespace,
            stream,
            event_type,
        };
        security
            .authorize(proven(ctx)?, &request)
            .await
            .map_err(|e| McpError::Forbidden(e.to_string()))
    }

    fn ledger(&self) -> McpResult<&Arc<ActionLedger>> {
        self.actions
            .as_ref()
            .ok_or_else(|| McpError::NotFound("action ledger".to_owned()))
    }

    async fn tool_action_begin(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let ns = namespace_arg(ctx, args);
        let mut body = args.clone();
        if let Some(body) = body.as_object_mut() {
            body.remove("namespace");
        }
        let request: BeginAction =
            serde_json::from_value(body).map_err(|e| McpError::InvalidParams(e.to_string()))?;
        self.authorize_event(ctx, &ns, ACTIONS_RESOURCE, &request.tool)
            .await?;
        let executor = subject(ctx);
        action_answer(self.ledger()?.begin(&ns, &executor, &request).await)
    }

    async fn tool_action_finish(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let ns = namespace_arg(ctx, args);
        let id = required_arg(args, "action_id")?.to_owned();
        let token = required_arg(args, "token")?.to_owned();
        let (happened, result) = outcome(args)?;
        self.authorize(ctx, Action::Publish, &ns, ACTIONS_RESOURCE)
            .await?;
        let ledger = self.ledger()?;
        action_answer(ledger.finish(&ns, &id, &token, happened, result).await)
    }

    async fn tool_action_resolve(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let ns = namespace_arg(ctx, args);
        let id = required_arg(args, "action_id")?.to_owned();
        let (happened, result) = outcome(args)?;
        self.authorize_event(ctx, &ns, ACTIONS_RESOURCE, RESOLVED_EVENT)
            .await?;
        let resolver = subject(ctx);
        let ledger = self.ledger()?;
        action_answer(ledger.resolve(&ns, &id, &resolver, happened, result).await)
    }

    async fn tool_action_vote(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let ns = namespace_arg(ctx, args);
        let id = required_arg(args, "action_id")?;
        let approve = args
            .get("approve")
            .and_then(Value::as_bool)
            .ok_or_else(|| McpError::InvalidParams("'approve' must be true or false".to_owned()))?;
        let reason = args
            .get("reason")
            .and_then(Value::as_str)
            .unwrap_or_default();
        self.authorize_event(ctx, &ns, ACTIONS_RESOURCE, VOTE_EVENT)
            .await?;
        let voter = subject(ctx);
        action_answer(self.ledger()?.vote(&ns, id, &voter, approve, reason).await)
    }

    async fn tool_saga_start(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let mut req: StartSagaRequest = serde_json::from_value(args.clone())
            .map_err(|e| McpError::InvalidParams(format!("invalid saga start params: {e}")))?;
        if req.namespace.is_empty() {
            req.namespace = normalize_namespace(&ctx.namespace);
        }
        self.authorize_agents(ctx, &req.namespace).await?;
        let rec = self.sagas.start(req).await?;
        Ok(ToolCallResult::ok_json(serde_json::to_value(rec)?))
    }

    async fn tool_saga_get(&self, ctx: &RequestContext, args: &Value) -> McpResult<ToolCallResult> {
        let saga_id = args
            .get("saga_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| McpError::InvalidParams("missing 'saga_id'".to_owned()))?;
        let rec = self
            .sagas
            .get(saga_id)
            .await
            .ok_or_else(|| McpError::NotFound(format!("saga '{saga_id}'")))?;
        self.authorize_agents(ctx, &rec.namespace).await?;
        Ok(ToolCallResult::ok_json(serde_json::to_value(rec)?))
    }

    async fn tool_schedule_create(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let mut req: CreateScheduleRequest = serde_json::from_value(args.clone())
            .map_err(|e| McpError::InvalidParams(format!("invalid schedule create params: {e}")))?;
        if req.namespace.is_empty() {
            req.namespace = normalize_namespace(&ctx.namespace);
        }
        // A schedule keeps publishing after its author's credential is gone, so creating one is an
        // administrative act in the namespace, as with pipes.
        self.authorize(ctx, Action::Admin, &req.namespace, &req.stream)
            .await?;
        // The scheduler publishes this payload later without a caller, so it must be admissible now.
        let payload = serde_json::to_vec(&req.payload)?;
        let mut probe = CloudEventEnvelope {
            event_type: req.event_type.clone(),
            partition_key: req.partition_key.clone(),
            payload: payload.clone().into(),
            ..CloudEventEnvelope::default()
        };
        self.admit(ctx, &req.namespace, &req.stream, &mut probe)
            .await?;
        if probe.payload != payload {
            return Err(McpError::InvalidParams(
                "a scheduled payload cannot contain secrets or PII fields".to_owned(),
            ));
        }
        let rec = self.scheduler.create(req).await?;
        Ok(ToolCallResult::ok_json(serde_json::to_value(rec)?))
    }

    async fn tool_schedule_list(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let ns = args
            .get("namespace")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        let mut schedules = Vec::new();
        for schedule in self.scheduler.list(ns) {
            if self
                .can_see_stream(ctx, &schedule.namespace, &schedule.stream)
                .await
            {
                schedules.push(schedule);
            }
        }
        Ok(ToolCallResult::ok_json(json!({ "schedules": schedules })))
    }

    async fn tool_pipe_create(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let mut req: CreatePipeRequest = serde_json::from_value(args.clone())
            .map_err(|e| McpError::InvalidParams(format!("invalid pipe create params: {e}")))?;
        if req.namespace.is_empty() {
            req.namespace = normalize_namespace(&ctx.namespace);
        }
        // A pipe keeps copying events after its author's credential is gone, so creating one is an
        // administrative act in the namespace.
        self.authorize(ctx, Action::Admin, &req.namespace, &req.target_stream)
            .await?;
        let rule = self.pipes.create(req).await?;
        Ok(ToolCallResult::ok_json(serde_json::to_value(rule)?))
    }

    async fn tool_pipe_list(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let ns = args
            .get("namespace")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        let mut pipes = Vec::new();
        for pipe in self.pipes.list(ns) {
            if self
                .can_see_stream(ctx, &pipe.namespace, &pipe.source_stream)
                .await
            {
                pipes.push(pipe);
            }
        }
        Ok(ToolCallResult::ok_json(json!({ "pipes": pipes })))
    }

    async fn tool_eval_compare(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let mut req: EvalCompareRequest = serde_json::from_value(args.clone()).map_err(|e| {
            McpError::InvalidParams(format!("invalid chaski_eval_compare args: {e}"))
        })?;
        if req.namespace.trim().is_empty() {
            req.namespace = normalize_namespace(&ctx.namespace);
        }
        self.authorize_read(ctx, &req.namespace, &req.baseline_stream)
            .await?;
        self.authorize_read(ctx, &req.namespace, &req.candidate_stream)
            .await?;
        // The archive is a system stream: a caller that may only read gets the report alone.
        let report = if self
            .is_allowed(ctx, Action::Publish, &req.namespace, EVALS_AUDIT_STREAM)
            .await
        {
            run_eval_compare(&self.broker, &req).await?
        } else {
            compare_streams(&self.broker, &req).await?
        };
        Ok(ToolCallResult::ok_json(serde_json::to_value(report)?))
    }

    async fn authorize_budget(&self, ctx: &RequestContext, budget_id: &str) -> McpResult<()> {
        match self.budgets.get_budget(budget_id) {
            Some(budget) => self.authorize_agents(ctx, &budget.namespace).await,
            None => Ok(()),
        }
    }

    async fn tool_budget_reserve(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let budget_id = args
            .get("budget_id")
            .and_then(Value::as_str)
            .ok_or_else(|| McpError::InvalidParams("missing 'budget_id'".to_owned()))?;
        let req: ReserveBudgetRequest = serde_json::from_value(args.clone()).map_err(|e| {
            McpError::InvalidParams(format!("invalid chaski_budget_reserve args: {e}"))
        })?;
        self.authorize_budget(ctx, budget_id).await?;
        match self.budgets.reserve(budget_id, req).await {
            Ok(res) => Ok(ToolCallResult::ok_json(serde_json::to_value(res)?)),
            Err(e) => Ok(ToolCallResult::error_text(e.to_string())),
        }
    }

    async fn tool_budget_settle(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let budget_id = args
            .get("budget_id")
            .and_then(Value::as_str)
            .ok_or_else(|| McpError::InvalidParams("missing 'budget_id'".to_owned()))?;
        let req: SettleBudgetRequest = serde_json::from_value(args.clone()).map_err(|e| {
            McpError::InvalidParams(format!("invalid chaski_budget_settle args: {e}"))
        })?;
        self.authorize_budget(ctx, budget_id).await?;
        match self.budgets.settle(budget_id, req).await {
            Ok(snap) => Ok(ToolCallResult::ok_json(serde_json::to_value(snap)?)),
            Err(e) => Ok(ToolCallResult::error_text(e.to_string())),
        }
    }

    async fn tool_budget_release(
        &self,
        ctx: &RequestContext,
        args: &Value,
    ) -> McpResult<ToolCallResult> {
        let budget_id = args
            .get("budget_id")
            .and_then(Value::as_str)
            .ok_or_else(|| McpError::InvalidParams("missing 'budget_id'".to_owned()))?;
        let reservation_id = args
            .get("reservation_id")
            .and_then(Value::as_str)
            .ok_or_else(|| McpError::InvalidParams("missing 'reservation_id'".to_owned()))?;
        self.authorize_budget(ctx, budget_id).await?;
        match self.budgets.release(budget_id, reservation_id).await {
            Ok(snap) => Ok(ToolCallResult::ok_json(serde_json::to_value(snap)?)),
            Err(e) => Ok(ToolCallResult::error_text(e.to_string())),
        }
    }

    async fn handle_resources_list(&self, ctx: &RequestContext) -> McpResult<Value> {
        let mut resources = vec![
            McpResource {
                uri: "chaski://streams".to_owned(),
                name: "Chaski Streams".to_owned(),
                description: "Catalog of all streams in the Chaski broker.".to_owned(),
                mime_type: "application/json".to_owned(),
            },
            McpResource {
                uri: "chaski://schemas".to_owned(),
                name: "Chaski Schema Subjects".to_owned(),
                description: "Catalog of all schema subjects in the Schema Registry.".to_owned(),
                mime_type: "application/json".to_owned(),
            },
            McpResource {
                uri: "chaski://agents".to_owned(),
                name: "Chaski Registered Agents".to_owned(),
                description: "Live directory of registered agents and MCP proxies.".to_owned(),
                mime_type: "application/json".to_owned(),
            },
        ];

        for s in self.broker.list_streams("").await? {
            let ns = &s.meta.config.namespace;
            if !self.can_see(ctx, ns) {
                continue;
            }
            let name = &s.meta.config.name;
            resources.push(McpResource {
                uri: format!("chaski://streams/{ns}/{name}"),
                name: format!("Stream {ns}/{name}"),
                description: format!("Recent events in stream {ns}/{name}."),
                mime_type: "application/json".to_owned(),
            });
        }

        for subject in self.schema_registry.list_subjects(false)? {
            if !self.can_see_subject(ctx, &subject) {
                continue;
            }
            resources.push(McpResource {
                uri: format!("chaski://schemas/{subject}"),
                name: format!("Schema {subject}"),
                description: format!("Latest schema contract for subject '{subject}'."),
                mime_type: "application/json".to_owned(),
            });
        }

        Ok(json!({ "resources": resources }))
    }

    async fn handle_resources_read(
        &self,
        ctx: &RequestContext,
        params: Option<Value>,
    ) -> McpResult<Value> {
        let uri = params
            .as_ref()
            .and_then(|p| p.get("uri"))
            .and_then(Value::as_str)
            .ok_or_else(|| McpError::InvalidParams("missing 'uri'".to_owned()))?;

        let content = if uri == "chaski://streams" {
            let streams = self.visible_streams(ctx, "").await?;
            let list: Vec<Value> = streams
                .into_iter()
                .map(|s| {
                    json!({
                        "namespace": s.meta.config.namespace,
                        "name": s.meta.config.name,
                        "total_messages": s.total_messages
                    })
                })
                .collect();
            serde_json::to_string(&list)?
        } else if let Some(rest) = uri.strip_prefix("chaski://streams/") {
            let (ns, name) = rest.split_once('/').ok_or_else(|| {
                McpError::InvalidParams(format!("expected chaski://streams/<ns>/<name>, got {uri}"))
            })?;
            self.authorize_read(ctx, ns, name).await?;
            let deliveries = self.broker.read_events(ns, name, 1, 50).await?;
            let list: Vec<Value> = deliveries
                .into_iter()
                .filter_map(|d| {
                    let seq = d.sequence;
                    let env = d.event?;
                    let payload: Value =
                        serde_json::from_slice(&env.payload).unwrap_or_else(|_| {
                            Value::String(String::from_utf8_lossy(&env.payload).into_owned())
                        });
                    Some(json!({
                        "sequence": seq,
                        "id": env.id,
                        "type": env.event_type,
                        "source": env.source,
                        "sender": env.sender,
                        "time_ns": env.time_ns,
                        "payload": payload
                    }))
                })
                .collect();
            serde_json::to_string(&list)?
        } else if uri == "chaski://schemas" {
            let mut subjects = self.schema_registry.list_subjects(false)?;
            subjects.retain(|subject| self.can_see_subject(ctx, subject));
            serde_json::to_string(&subjects)?
        } else if let Some(subject) = uri.strip_prefix("chaski://schemas/") {
            if !self.can_see_subject(ctx, subject) {
                return Err(McpError::Forbidden(format!("schema subject '{subject}'")));
            }
            let schema = self.schema_registry.get_latest(subject)?;
            serde_json::to_string(&schema)?
        } else if uri == "chaski://agents" {
            let mut agents = Vec::new();
            for agent in self.agent_registry.list("") {
                if self
                    .is_allowed(ctx, Action::ManageAgents, &agent.namespace, "agents")
                    .await
                {
                    agents.push(agent);
                }
            }
            serde_json::to_string(&agents)?
        } else {
            return Err(McpError::NotFound(format!("unknown resource URI '{uri}'")));
        };

        let rc = ResourceContent {
            uri: uri.to_owned(),
            mime_type: "application/json".to_owned(),
            text: content,
        };
        Ok(json!({ "contents": [rc] }))
    }

    async fn handle_tasks_get(
        &self,
        ctx: &RequestContext,
        params: Option<Value>,
    ) -> McpResult<Value> {
        let task_id = params
            .as_ref()
            .and_then(|p| p.get("taskId").or_else(|| p.get("task_id")))
            .and_then(Value::as_str)
            .ok_or_else(|| McpError::InvalidParams("missing 'taskId'".to_owned()))?;
        let task = self
            .task_manager
            .get_task(task_id)
            .await
            .ok_or_else(|| McpError::NotFound(format!("task '{task_id}'")))?;
        self.authorize_agents(ctx, &task.namespace).await?;
        Ok(serde_json::to_value(task)?)
    }

    async fn handle_tasks_list(
        &self,
        ctx: &RequestContext,
        params: Option<Value>,
    ) -> McpResult<Value> {
        let ns = params
            .as_ref()
            .and_then(|p| p.get("namespace"))
            .and_then(Value::as_str)
            .unwrap_or(&ctx.namespace);
        self.authorize_agents(ctx, ns).await?;
        let mut tasks = self.task_manager.list_tasks(ns).await;
        tasks.retain(|t| self.can_see(ctx, &t.namespace));
        Ok(json!({ "tasks": tasks }))
    }

    async fn handle_events_poll(
        &self,
        ctx: &RequestContext,
        params: Option<Value>,
    ) -> McpResult<Value> {
        let p: EventsPollParams = serde_json::from_value(
            params
                .ok_or_else(|| McpError::InvalidParams("missing events/poll params".to_owned()))?,
        )
        .map_err(|e| McpError::InvalidParams(format!("invalid events/poll params: {e}")))?;
        self.authorize_read(ctx, &p.namespace, &p.stream).await?;
        let res = poll_stream_events(&self.broker, &p).await?;
        Ok(serde_json::to_value(res)?)
    }

    async fn emit_audit_event(&self, record: &McpAuditRecord) {
        // Ensure `_sys.audit.mcp` exists (schemaless system stream).
        let mut cfg = StreamConfig::new("default", MCP_AUDIT_STREAM);
        cfg.schemaless = true;
        let _ = self.broker.create_stream(cfg);

        let Ok(payload) = serde_json::to_vec(record) else {
            return;
        };
        let env = CloudEventEnvelope {
            id: Uuid::now_v7().to_string(),
            source: "chaski://gateway/mcp".to_owned(),
            specversion: "1.0".to_owned(),
            event_type: "chaski.audit.mcp.tool_call".to_owned(),
            datacontenttype: "application/json".to_owned(),
            payload: payload.into(),
            partition_key: record.tool_name.clone(),
            sender: record.agent_id.clone(),
            task_id: record.task_id.clone(),
            traceparent: record.traceparent.clone(),
            ..CloudEventEnvelope::default()
        };
        if let Err(err) = self.broker.publish("default", MCP_AUDIT_STREAM, env).await {
            warn!(error = %err, "failed to emit _sys.audit.mcp event");
        }
    }
}

fn proven(ctx: &RequestContext) -> McpResult<&Principal> {
    ctx.principal
        .as_ref()
        .ok_or_else(|| McpError::Forbidden("credential required".to_owned()))
}

fn subject(ctx: &RequestContext) -> String {
    ctx.principal
        .as_ref()
        .map_or_else(|| "anonymous".to_owned(), |p| p.subject.clone())
}

fn action_answer<T: serde::Serialize>(done: Result<T, ActionError>) -> McpResult<ToolCallResult> {
    let done = done.map_err(|e| match e {
        ActionError::NotFound(_) => McpError::NotFound(e.to_string()),
        ActionError::Storage(reason) => chaski_core::BrokerError::ControlPlane(reason).into(),
        ActionError::Invalid(_) | ActionError::Conflict(_) => {
            McpError::InvalidParams(e.to_string())
        }
    })?;
    Ok(ToolCallResult::ok_json(serde_json::to_value(done)?))
}

fn outcome(args: &Value) -> McpResult<(bool, Value)> {
    let happened = args
        .get("happened")
        .and_then(Value::as_bool)
        .ok_or_else(|| McpError::InvalidParams("missing 'happened'".to_owned()))?;
    Ok((happened, args.get("result").cloned().unwrap_or_default()))
}

fn namespace_arg(ctx: &RequestContext, args: &Value) -> String {
    let given = args.get("namespace").and_then(Value::as_str);
    normalize_namespace(given.filter(|s| !s.is_empty()).unwrap_or(&ctx.namespace))
}

fn required_arg<'a>(args: &'a Value, name: &str) -> McpResult<&'a str> {
    args.get(name)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| McpError::InvalidParams(format!("missing '{name}'")))
}

fn make_tool(name: &str, description: &str, input_schema: Value, read_only: bool) -> McpTool {
    McpTool {
        name: name.to_owned(),
        description: description.to_owned(),
        input_schema,
        annotations: BTreeMap::from([("readOnlyHint".to_owned(), Value::Bool(read_only))]),
    }
}

fn sha256_hex(val: &Value) -> String {
    let bytes = serde_json::to_vec(val).unwrap_or_default();
    let digest = Sha256::digest(&bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}
