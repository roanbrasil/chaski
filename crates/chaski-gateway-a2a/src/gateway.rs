//! Unified A2A `v1.0` Server & Client Federation Gateway.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chaski_agents::{AgentRegistry, RoutingStrategy, TaskManager, TaskState};
use chaski_auth::outbound_client;
use chaski_core::{Broker, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{RwLock, broadcast};
use tracing::warn;
use uuid::Uuid;

use crate::client::{A2aClient, RemoteA2aConfig, RemoteA2aSummary, RemoteA2aTransport};
use crate::error::{A2aError, A2aResult};
use crate::protocol::{
    A2A_AUDIT_STREAM, A2A_PROTOCOL_VERSION, A2aAgentCard, A2aCapabilities, A2aRpcRequest,
    A2aRpcResponse, A2aSkill, A2aStreamEvent, A2aTask, AgentInterface, PushNotificationConfig,
    SendMessageParams,
};
use crate::ssrf::validate_a2a_url;

/// Telemetry snapshot for [`A2aGateway`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct A2aGatewayStats {
    /// Total incoming `SendMessage` / `SendStreamingMessage` calls.
    pub messages_received: u64,
    /// Tasks delegated to federated remote A2A agents.
    pub remote_delegations: u64,
    /// Tasks canceled via A2A `CancelTask`.
    pub tasks_canceled: u64,
    /// Push notification webhook deliveries attempted.
    pub push_notifications_sent: u64,
    /// Number of federated remote A2A agents.
    pub federated_agents: usize,
}

/// Native A2A `v1.0` Server & Client Federation Gateway wired to Chaski's core subsystems.
#[derive(Debug)]
pub struct A2aGateway {
    broker: Arc<Broker>,
    agent_registry: Arc<AgentRegistry>,
    task_manager: Arc<TaskManager>,
    client: Arc<A2aClient>,
    push_configs: RwLock<HashMap<String, PushNotificationConfig>>,
    events: broadcast::Sender<A2aStreamEvent>,
    signing_secret: RwLock<Option<(String, Vec<u8>)>>,
    messages_received: AtomicU64,
    remote_delegations: AtomicU64,
    tasks_canceled: AtomicU64,
    push_notifications_sent: AtomicU64,
}

impl A2aGateway {
    /// Creates a new [`A2aGateway`] wired to `broker`, `agent_registry`, and `task_manager`.
    #[must_use]
    pub fn new(
        broker: Arc<Broker>,
        agent_registry: Arc<AgentRegistry>,
        task_manager: Arc<TaskManager>,
    ) -> Self {
        let client = Arc::new(A2aClient::new(Arc::clone(&agent_registry)));
        let (events, _) = broadcast::channel(512);
        Self {
            broker,
            agent_registry,
            task_manager,
            client,
            push_configs: RwLock::new(HashMap::new()),
            events,
            signing_secret: RwLock::new(None),
            messages_received: AtomicU64::new(0),
            remote_delegations: AtomicU64::new(0),
            tasks_canceled: AtomicU64::new(0),
            push_notifications_sent: AtomicU64::new(0),
        }
    }

    /// Configures an `HS256` signing key for `/.well-known/agent-card.json` JWS signatures.
    pub async fn set_card_signing_key(&self, key_id: impl Into<String>, secret: Vec<u8>) {
        *self.signing_secret.write().await = Some((key_id.into(), secret));
    }

    /// Returns a handle to the federated [`A2aClient`].
    #[must_use]
    pub fn client(&self) -> &Arc<A2aClient> {
        &self.client
    }

    /// Subscribes to live A2A task status & artifact events for SSE streaming.
    #[must_use]
    pub fn subscribe_events(&self) -> broadcast::Receiver<A2aStreamEvent> {
        self.events.subscribe()
    }

    /// Dynamically builds the A2A `v1.0` Agent Card from live `AgentRegistry` capabilities.
    pub async fn agent_card(&self, base_url: &str) -> A2aAgentCard {
        let base = base_url.trim_end_matches('/');
        let agents = self.agent_registry.list("").await;
        let mut skills = Vec::new();
        for agent in agents {
            for cap in agent.capabilities {
                skills.push(A2aSkill {
                    id: cap.name.clone(),
                    name: cap.name,
                    description: cap.description,
                    tags: vec![agent.namespace.clone(), agent.agent_id.clone()],
                });
            }
        }
        skills.sort_by(|a, b| a.id.cmp(&b.id));
        skills.dedup_by(|a, b| a.id == b.id);

        let mut card = A2aAgentCard {
            protocol_version: A2A_PROTOCOL_VERSION.to_owned(),
            name: "Chaski Event Broker".to_owned(),
            description: "Event-driven AI agent broker exposing registered agents and federated skills over A2A v1.0.".to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            supported_interfaces: vec![
                AgentInterface {
                    url: format!("{base}/a2a"),
                    protocol_binding: "JSONRPC".to_owned(),
                    protocol_version: A2A_PROTOCOL_VERSION.to_owned(),
                },
                AgentInterface {
                    url: format!("{base}/a2a/v1"),
                    protocol_binding: "HTTP+JSON".to_owned(),
                    protocol_version: A2A_PROTOCOL_VERSION.to_owned(),
                },
            ],
            capabilities: A2aCapabilities {
                streaming: true,
                push_notifications: true,
                state_transition_history: true,
            },
            skills,
            signatures: Vec::new(),
        };

        if let Some((kid, secret)) = self.signing_secret.read().await.as_ref() {
            card.sign_hs256(kid, secret);
        }

        card
    }

    /// Dispatches an A2A `v1.0` JSON-RPC 2.0 request (`POST /a2a`).
    pub async fn handle_rpc(&self, req: A2aRpcRequest) -> A2aRpcResponse {
        let id = req.id.clone();
        let res = match req.method.as_str() {
            "message/send" | "SendMessage" => self.rpc_send_message(req.params).await,
            "tasks/get" | "GetTask" => self.rpc_get_task(req.params).await,
            "tasks/list" | "ListTasks" => self.rpc_list_tasks(req.params).await,
            "tasks/cancel" | "CancelTask" => self.rpc_cancel_task(req.params).await,
            "tasks/pushNotificationConfig/set" | "SetTaskPushNotificationConfig" => {
                self.rpc_set_push_config(req.params).await
            }
            "tasks/pushNotificationConfig/get" | "GetTaskPushNotificationConfig" => {
                self.rpc_get_push_config(req.params).await
            }
            other => Err(A2aError::MethodNotFound(other.to_owned())),
        };

        match res {
            Ok(v) => A2aRpcResponse::ok(id, v),
            Err(e) => A2aRpcResponse::err(id, e.jsonrpc_code(), e.to_string()),
        }
    }

    /// Handles `SendMessage` (`message/send` or `POST /a2a/v1/message:send`).
    ///
    /// Routes the requested skill via [`AgentRegistry`]. If routed to a federated remote A2A
    /// agent (`a2a-remote:<name>`), delegates to that remote agent; otherwise creates a local
    /// task in [`TaskManager`], broadcasts an SSE event, audits to `_sys.audit.a2a`, and fires
    /// any attached push notification webhook.
    ///
    /// # Errors
    /// Returns [`A2aError`] on SSRF-blocked push URL or remote delegation failure.
    pub async fn send_message(&self, params: SendMessageParams) -> A2aResult<A2aTask> {
        self.messages_received.fetch_add(1, Ordering::Relaxed);

        if let Some(push) = &params.push_notification_config {
            validate_a2a_url(&push.url, push.allow_private_urls)?;
        }

        let ns = params.target_namespace();

        let skill = params
            .skill
            .clone()
            .or_else(|| {
                params
                    .message
                    .metadata
                    .get("skill")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
            })
            .unwrap_or_else(|| "default".to_owned());

        // Route via AgentRegistry if a healthy agent advertises this skill.
        let routed = self
            .agent_registry
            .route_capability(&ns, &skill, None, RoutingStrategy::LeastLoaded)
            .await
            .ok();

        // If routed to a federated remote A2A agent, delegate directly!
        if let Some(card) = &routed
            && let Some(remote_name) = card.agent_id.strip_prefix("a2a-remote:")
        {
            self.remote_delegations.fetch_add(1, Ordering::Relaxed);
            let remote_task = self.client.send_to_remote(remote_name, params).await?;
            self.emit_audit("remote_send_message", &remote_task.id, &skill, &ns)
                .await;
            return Ok(remote_task);
        }

        let assigned_agent = routed.map(|c| c.agent_id);
        let input = serde_json::to_value(&params.message)?;
        let mut record = self
            .task_manager
            .submit_task(&ns, &skill, assigned_agent.clone(), None, input, 0)
            .await;

        // If an agent was matched immediately, transition SUBMITTED -> WORKING.
        if assigned_agent.is_some()
            && let Ok(working) = self
                .task_manager
                .transition(&record.task_id, TaskState::Working, None, None)
                .await
        {
            record = working;
        }

        if let Some(push) = params.push_notification_config {
            self.push_configs
                .write()
                .await
                .insert(record.task_id.clone(), push);
        }

        let task = A2aTask::from(&record);
        self.broadcast_and_push(&task, "statusUpdate", record.state.is_terminal())
            .await;
        self.emit_audit("send_message", &task.id, &skill, &ns).await;

        Ok(task)
    }

    /// Fetches a task by ID (`GetTask`).
    ///
    /// # Errors
    /// Returns [`A2aError::TaskNotFound`] if the task does not exist.
    pub async fn get_task(&self, task_id: &str) -> A2aResult<A2aTask> {
        let record = self
            .task_manager
            .get_task(task_id)
            .await
            .ok_or_else(|| A2aError::TaskNotFound(task_id.to_owned()))?;
        Ok(A2aTask::from(&record))
    }

    /// Returns the namespace that owns `task_id`.
    pub async fn task_namespace(&self, task_id: &str) -> Option<String> {
        self.task_manager
            .get_task(task_id)
            .await
            .map(|record| record.namespace)
    }

    /// Lists tasks in `namespace` (`""` = all namespaces).
    pub async fn list_tasks(&self, namespace: &str) -> Vec<A2aTask> {
        self.task_manager
            .list_tasks(namespace)
            .await
            .iter()
            .map(A2aTask::from)
            .collect()
    }

    /// Cancels a task (with cascading child cancel in [`TaskManager`]) and notifies subscribers.
    ///
    /// # Errors
    /// Returns [`A2aError::TaskNotFound`] if the task does not exist.
    pub async fn cancel_task(&self, task_id: &str, reason: &str) -> A2aResult<A2aTask> {
        let _ = self
            .task_manager
            .cancel_task(task_id, reason)
            .await
            .map_err(|_| A2aError::TaskNotFound(task_id.to_owned()))?;
        self.tasks_canceled.fetch_add(1, Ordering::Relaxed);
        let record = self
            .task_manager
            .get_task(task_id)
            .await
            .ok_or_else(|| A2aError::TaskNotFound(task_id.to_owned()))?;
        let task = A2aTask::from(&record);
        self.broadcast_and_push(&task, "statusUpdate", true).await;
        self.emit_audit(
            "cancel_task",
            &task.id,
            &record.capability,
            &record.namespace,
        )
        .await;
        Ok(task)
    }

    /// Sets a push notification webhook for `task_id` after enforcing SSRF CIDR rules.
    ///
    /// # Errors
    /// Returns [`A2aError::TaskNotFound`] or [`A2aError::SsrfBlocked`].
    pub async fn set_push_notification_config(
        &self,
        task_id: &str,
        config: PushNotificationConfig,
    ) -> A2aResult<PushNotificationConfig> {
        if self.task_manager.get_task(task_id).await.is_none() {
            return Err(A2aError::TaskNotFound(task_id.to_owned()));
        }
        validate_a2a_url(&config.url, config.allow_private_urls)?;
        self.push_configs
            .write()
            .await
            .insert(task_id.to_owned(), config.clone());
        Ok(config)
    }

    /// Gets the push notification config for `task_id`, if set.
    ///
    /// # Errors
    /// Returns [`A2aError::TaskNotFound`] if the task or config does not exist.
    pub async fn get_push_notification_config(
        &self,
        task_id: &str,
    ) -> A2aResult<PushNotificationConfig> {
        self.push_configs
            .read()
            .await
            .get(task_id)
            .cloned()
            .ok_or_else(|| A2aError::TaskNotFound(format!("push config for task '{task_id}'")))
    }

    /// Registers a federated remote A2A agent over HTTP.
    ///
    /// # Errors
    /// Returns [`A2aError`] on SSRF block or remote discovery failure.
    pub async fn register_remote_http(
        &self,
        config: RemoteA2aConfig,
    ) -> A2aResult<RemoteA2aSummary> {
        self.client.register_http(config).await
    }

    /// Registers a federated remote A2A agent with a custom [`RemoteA2aTransport`].
    ///
    /// # Errors
    /// Returns [`A2aError`] on SSRF block or remote discovery failure.
    pub async fn register_remote_with_transport(
        &self,
        config: RemoteA2aConfig,
        transport: Arc<dyn RemoteA2aTransport>,
    ) -> A2aResult<RemoteA2aSummary> {
        self.client.register_with_transport(config, transport).await
    }

    /// Unregisters a federated remote A2A agent.
    pub async fn unregister_remote(&self, name: &str) -> bool {
        self.client.unregister(name).await
    }

    /// Lists federated remote A2A agents.
    pub async fn list_remotes(&self) -> Vec<RemoteA2aSummary> {
        self.client.list().await
    }

    /// Returns gateway telemetry statistics.
    pub async fn stats(&self) -> A2aGatewayStats {
        A2aGatewayStats {
            messages_received: self.messages_received.load(Ordering::Relaxed),
            remote_delegations: self.remote_delegations.load(Ordering::Relaxed),
            tasks_canceled: self.tasks_canceled.load(Ordering::Relaxed),
            push_notifications_sent: self.push_notifications_sent.load(Ordering::Relaxed),
            federated_agents: self.client.count().await,
        }
    }

    async fn rpc_send_message(&self, params: Option<Value>) -> A2aResult<Value> {
        let p: SendMessageParams = serde_json::from_value(
            params.ok_or_else(|| A2aError::InvalidParams("missing params".to_owned()))?,
        )
        .map_err(|e| A2aError::InvalidParams(e.to_string()))?;
        let task = self.send_message(p).await?;
        Ok(serde_json::to_value(task)?)
    }

    async fn rpc_get_task(&self, params: Option<Value>) -> A2aResult<Value> {
        let task_id = params
            .as_ref()
            .and_then(|p| p.get("id").or_else(|| p.get("taskId")))
            .and_then(Value::as_str)
            .ok_or_else(|| A2aError::InvalidParams("missing 'id'".to_owned()))?;
        let task = self.get_task(task_id).await?;
        Ok(serde_json::to_value(task)?)
    }

    async fn rpc_list_tasks(&self, params: Option<Value>) -> A2aResult<Value> {
        let ns = params
            .as_ref()
            .and_then(|p| p.get("contextId").or_else(|| p.get("namespace")))
            .and_then(Value::as_str)
            .unwrap_or("");
        let tasks = self.list_tasks(ns).await;
        Ok(json!({ "tasks": tasks }))
    }

    async fn rpc_cancel_task(&self, params: Option<Value>) -> A2aResult<Value> {
        let task_id = params
            .as_ref()
            .and_then(|p| p.get("id").or_else(|| p.get("taskId")))
            .and_then(Value::as_str)
            .ok_or_else(|| A2aError::InvalidParams("missing 'id'".to_owned()))?;
        let reason = params
            .as_ref()
            .and_then(|p| p.get("reason"))
            .and_then(Value::as_str)
            .unwrap_or("canceled via A2A");
        let task = self.cancel_task(task_id, reason).await?;
        Ok(serde_json::to_value(task)?)
    }

    async fn rpc_set_push_config(&self, params: Option<Value>) -> A2aResult<Value> {
        let params = params.ok_or_else(|| A2aError::InvalidParams("missing params".to_owned()))?;
        let task_id = params
            .get("id")
            .or_else(|| params.get("taskId"))
            .and_then(Value::as_str)
            .ok_or_else(|| A2aError::InvalidParams("missing 'id'".to_owned()))?;
        let cfg_val = params
            .get("pushNotificationConfig")
            .cloned()
            .unwrap_or_else(|| params.clone());
        let cfg: PushNotificationConfig =
            serde_json::from_value(cfg_val).map_err(|e| A2aError::InvalidParams(e.to_string()))?;
        let saved = self.set_push_notification_config(task_id, cfg).await?;
        Ok(serde_json::to_value(saved)?)
    }

    async fn rpc_get_push_config(&self, params: Option<Value>) -> A2aResult<Value> {
        let task_id = params
            .as_ref()
            .and_then(|p| p.get("id").or_else(|| p.get("taskId")))
            .and_then(Value::as_str)
            .ok_or_else(|| A2aError::InvalidParams("missing 'id'".to_owned()))?;
        let saved = self.get_push_notification_config(task_id).await?;
        Ok(serde_json::to_value(saved)?)
    }

    async fn broadcast_and_push(&self, task: &A2aTask, kind: &str, is_final: bool) {
        let event = A2aStreamEvent {
            task_id: task.id.clone(),
            kind: kind.to_owned(),
            task: task.clone(),
            r#final: is_final,
        };
        let _ = self.events.send(event.clone());

        let push = if is_final {
            // Nothing follows the final update, so its configuration is no longer needed.
            self.push_configs.write().await.remove(&task.id)
        } else {
            self.push_configs.read().await.get(&task.id).cloned()
        };
        if let Some(cfg) = push {
            self.push_notifications_sent.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                let client = match outbound_client(Duration::from_secs(5), cfg.allow_private_urls) {
                    Ok(client) => client,
                    Err(err) => {
                        warn!(error = %err, "A2A push notification client unavailable");
                        return;
                    }
                };
                let mut req = client.post(&cfg.url).json(&event);
                if let Some(token) = cfg.token {
                    req = req.header("X-A2A-Notification-Token", token);
                }
                if let Err(err) = req.send().await {
                    warn!(url = %cfg.url, error = %err, "A2A push notification delivery failed");
                }
            });
        }
    }

    async fn emit_audit(&self, action: &str, task_id: &str, skill: &str, namespace: &str) {
        let mut cfg = StreamConfig::new("default", A2A_AUDIT_STREAM);
        cfg.schemaless = true;
        let _ = self.broker.create_stream(cfg);

        let payload = serde_json::to_vec(&json!({
            "action": action,
            "task_id": task_id,
            "skill": skill,
            "namespace": namespace,
            "protocol_version": A2A_PROTOCOL_VERSION,
            "timestamp_ns": now_ns(),
        }))
        .unwrap_or_default();

        let env = CloudEventEnvelope {
            id: Uuid::now_v7().to_string(),
            source: "chaski://gateway/a2a".to_owned(),
            specversion: "1.0".to_owned(),
            event_type: format!("chaski.audit.a2a.{action}"),
            datacontenttype: "application/json".to_owned(),
            payload: payload.into(),
            partition_key: task_id.to_owned(),
            task_id: task_id.to_owned(),
            ..CloudEventEnvelope::default()
        };
        if let Err(err) = self.broker.publish("default", A2A_AUDIT_STREAM, env).await {
            warn!(error = %err, "failed to emit _sys.audit.a2a event");
        }
    }
}
