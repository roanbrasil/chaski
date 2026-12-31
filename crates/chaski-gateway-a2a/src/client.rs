//! A2A `v1.0` Client Federation: discovers external A2A agents via `/.well-known/agent-card.json`,
//! registers their skills in [`AgentRegistry`], and forwards tasks via `SendMessage`.
//!
//! Registrations are saved with the card that was fetched. The connection is made on the first
//! message, and its address is checked again then, also after a restart.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use chaski_agents::{AgentCard, AgentRegistry, CapabilitySpec};
use chaski_auth::outbound_client;
use chaski_core::{Durable, Registry, normalize_namespace, now_ns};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::error::{A2aError, A2aResult};
use crate::protocol::{
    A2A_PROTOCOL_VERSION, A2aAgentCard, A2aRpcRequest, A2aRpcResponse, A2aTask, SendMessageParams,
};
use crate::ssrf::validate_a2a_url;

/// Configuration for federating an external A2A `v1.0` agent into Chaski.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteA2aConfig {
    /// Logical unique name for this federated agent (e.g. `"legal-review"`).
    pub name: String,
    /// Base URL hosting `/.well-known/agent-card.json` (e.g. `"https://agent.partner.com"`).
    pub base_url: String,
    /// Tenant namespace where bridged skills are registered.
    #[serde(default = "default_ns")]
    pub namespace: String,
    /// Optional auth header value (e.g. `"Bearer ..."`), redacted from list APIs.
    #[serde(default, skip_serializing)]
    pub auth_token: Option<String>,
    /// HTTP timeout in milliseconds.
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// Allow private/loopback URLs (default `false` — SSRF guard active).
    #[serde(default)]
    pub allow_private_urls: bool,
}

fn default_ns() -> String {
    "default".to_owned()
}

const fn default_timeout_ms() -> u64 {
    15_000
}

/// Public summary of a federated remote A2A agent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteA2aSummary {
    /// Logical remote agent name.
    pub name: String,
    /// Base URL.
    pub base_url: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Bridged `AgentRegistry` ID (`a2a-remote:<name>`).
    pub bridged_agent_id: String,
    /// Discovered A2A `v1.0` Agent Card.
    pub card: A2aAgentCard,
}

/// Pluggable transport for talking to an external A2A `v1.0` agent.
#[async_trait]
pub trait RemoteA2aTransport: Send + Sync + std::fmt::Debug {
    /// Fetches the remote agent's `/.well-known/agent-card.json`.
    async fn fetch_agent_card(&self) -> A2aResult<A2aAgentCard>;

    /// Sends a message/task to the remote A2A agent via `SendMessage`.
    async fn send_message(&self, params: SendMessageParams) -> A2aResult<A2aTask>;
}

/// Real HTTP A2A `v1.0` client transport.
#[derive(Debug)]
pub struct HttpA2aTransport {
    name: String,
    base_url: String,
    auth_token: Option<String>,
    client: reqwest::Client,
}

impl HttpA2aTransport {
    /// Creates an HTTP A2A transport for `config`.
    ///
    /// # Errors
    /// Returns [`A2aError::Remote`] if the HTTP client cannot be created.
    pub fn new(config: &RemoteA2aConfig) -> A2aResult<Self> {
        let client = outbound_client(
            Duration::from_millis(config.timeout_ms.max(100)),
            config.allow_private_urls,
        )
        .map_err(|e| A2aError::Remote {
            agent: config.name.clone(),
            message: format!("failed to build HTTP client: {e}"),
        })?;
        Ok(Self {
            name: config.name.clone(),
            base_url: config.base_url.trim_end_matches('/').to_owned(),
            auth_token: config.auth_token.clone(),
            client,
        })
    }
}

#[async_trait]
impl RemoteA2aTransport for HttpA2aTransport {
    async fn fetch_agent_card(&self) -> A2aResult<A2aAgentCard> {
        let url = format!("{}/.well-known/agent-card.json", self.base_url);
        let mut req = self.client.get(&url);
        if let Some(tok) = &self.auth_token {
            req = req.header("Authorization", tok);
        }
        let resp = req.send().await.map_err(|e| A2aError::Remote {
            agent: self.name.clone(),
            message: format!("GET {url} failed: {e}"),
        })?;
        if !resp.status().is_success() {
            return Err(A2aError::Remote {
                agent: self.name.clone(),
                message: format!("GET {url} returned HTTP {}", resp.status()),
            });
        }
        resp.json::<A2aAgentCard>()
            .await
            .map_err(|e| A2aError::Remote {
                agent: self.name.clone(),
                message: format!("invalid agent-card.json: {e}"),
            })
    }

    async fn send_message(&self, params: SendMessageParams) -> A2aResult<A2aTask> {
        let url = format!("{}/a2a", self.base_url);
        let mut params = serde_json::to_value(params)?;
        // A2A 1.0 names roles by their enum value.
        let role = &mut params["message"]["role"];
        match role.as_str() {
            Some("user") => *role = json!("ROLE_USER"),
            Some("agent") => *role = json!("ROLE_AGENT"),
            _ => {}
        }
        let body = A2aRpcRequest {
            jsonrpc: "2.0".to_owned(),
            id: Some(Value::String(Uuid::now_v7().to_string())),
            method: "SendMessage".to_owned(),
            params: Some(params),
        };
        let mut req = self
            .client
            .post(&url)
            .header("A2A-Version", A2A_PROTOCOL_VERSION)
            .json(&body);
        if let Some(tok) = &self.auth_token {
            req = req.header("Authorization", tok);
        }
        let resp = req.send().await.map_err(|e| A2aError::Remote {
            agent: self.name.clone(),
            message: format!("POST {url} failed: {e}"),
        })?;
        if !resp.status().is_success() {
            return Err(A2aError::Remote {
                agent: self.name.clone(),
                message: format!("POST {url} returned HTTP {}", resp.status()),
            });
        }
        let rpc: A2aRpcResponse = resp.json().await.map_err(|e| A2aError::Remote {
            agent: self.name.clone(),
            message: format!("invalid JSON-RPC response: {e}"),
        })?;
        if let Some(err) = rpc.error {
            return Err(A2aError::Remote {
                agent: self.name.clone(),
                message: format!("RPC error {}: {}", err.code, err.message),
            });
        }
        // Version 1.0 wraps the task. Earlier servers return it alone.
        let mut val = rpc.result.unwrap_or_else(|| json!({}));
        if let Some(task) = val.get_mut("task") {
            val = task.take();
        }
        serde_json::from_value(val).map_err(|e| A2aError::Remote {
            agent: self.name.clone(),
            message: format!("invalid A2aTask payload: {e}"),
        })
    }
}

/// Callback type for [`MockA2aTransport`].
pub type MockA2aHandler = Arc<dyn Fn(SendMessageParams) -> A2aResult<A2aTask> + Send + Sync>;

/// Deterministic in-memory A2A remote agent transport for offline demos and tests.
pub struct MockA2aTransport {
    card: A2aAgentCard,
    handler: MockA2aHandler,
}

impl std::fmt::Debug for MockA2aTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockA2aTransport")
            .field("name", &self.card.name)
            .finish_non_exhaustive()
    }
}

impl MockA2aTransport {
    /// Creates a mock remote A2A agent with a fixed [`A2aAgentCard`] and handler.
    pub fn new(card: A2aAgentCard, handler: MockA2aHandler) -> Self {
        Self { card, handler }
    }
}

#[async_trait]
impl RemoteA2aTransport for MockA2aTransport {
    async fn fetch_agent_card(&self) -> A2aResult<A2aAgentCard> {
        Ok(self.card.clone())
    }

    async fn send_message(&self, params: SendMessageParams) -> A2aResult<A2aTask> {
        (self.handler)(params)
    }
}

/// Saved form of a registration. The token is a separate field because `config` never serializes
/// it.
#[derive(Clone, Serialize, Deserialize)]
struct SavedRemote {
    /// Differs for every registration, so that a changed one is noticed.
    registration: Uuid,
    config: RemoteA2aConfig,
    auth_token: Option<String>,
    card: A2aAgentCard,
}

impl SavedRemote {
    fn bridged_agent_id(&self) -> String {
        format!("a2a-remote:{}", self.config.name)
    }

    fn summary(&self) -> RemoteA2aSummary {
        RemoteA2aSummary {
            name: self.config.name.clone(),
            base_url: self.config.base_url.clone(),
            namespace: self.config.namespace.clone(),
            bridged_agent_id: self.bridged_agent_id(),
            card: self.card.clone(),
        }
    }
}

/// The connections of this process, with the registration that each one belongs to.
type Connections = HashMap<String, (Uuid, Arc<dyn RemoteA2aTransport>)>;

/// Manages federated remote A2A `v1.0` agents and bridges their skills into [`AgentRegistry`].
#[derive(Debug)]
pub struct A2aClient {
    remotes: Registry<SavedRemote>,
    connections: Mutex<Connections>,
    agent_registry: Arc<AgentRegistry>,
}

impl A2aClient {
    /// Creates an [`A2aClient`] bound to `agent_registry`.
    #[must_use]
    pub fn new(agent_registry: Arc<AgentRegistry>) -> Self {
        Self {
            remotes: Registry::default(),
            connections: Mutex::default(),
            agent_registry,
        }
    }

    /// Restores the remote agents saved in `durable` and keeps them up to date.
    ///
    /// # Errors
    /// Returns [`A2aError::Broker`] if saved agents cannot be read.
    pub fn with_durable(mut self, durable: Durable) -> A2aResult<Self> {
        self.remotes = Registry::open(durable)?;
        Ok(self)
    }

    fn connections(&self) -> MutexGuard<'_, Connections> {
        self.connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The connection to `remote`, made anew after a restart or a changed registration.
    fn connect(&self, remote: &SavedRemote) -> A2aResult<Arc<dyn RemoteA2aTransport>> {
        let mut connections = self.connections();
        if let Some((registration, transport)) = connections.get(&remote.config.name)
            && *registration == remote.registration
        {
            return Ok(Arc::clone(transport));
        }
        validate_a2a_url(&remote.config.base_url, remote.config.allow_private_urls)?;
        let transport: Arc<dyn RemoteA2aTransport> =
            Arc::new(HttpA2aTransport::new(&RemoteA2aConfig {
                auth_token: remote.auth_token.clone(),
                ..remote.config.clone()
            })?);
        connections.insert(
            remote.config.name.clone(),
            (remote.registration, Arc::clone(&transport)),
        );
        Ok(transport)
    }

    /// Registers a remote A2A agent over HTTP, validates SSRF, fetches its Agent Card,
    /// and bridges its skills into [`AgentRegistry`].
    ///
    /// # Errors
    /// Returns [`A2aError::SsrfBlocked`], [`A2aError::InvalidParams`], or [`A2aError::Remote`].
    pub async fn register_http(&self, config: RemoteA2aConfig) -> A2aResult<RemoteA2aSummary> {
        validate_a2a_url(&config.base_url, config.allow_private_urls)?;
        let transport = Arc::new(HttpA2aTransport::new(&config)?);
        self.register_with_transport(config, transport).await
    }

    /// Registers a remote A2A agent with a custom [`RemoteA2aTransport`].
    ///
    /// # Errors
    /// Returns [`A2aError::InvalidParams`], [`A2aError::SsrfBlocked`], or [`A2aError::Remote`].
    /// Also fails if the registration cannot be saved.
    pub async fn register_with_transport(
        &self,
        mut config: RemoteA2aConfig,
        transport: Arc<dyn RemoteA2aTransport>,
    ) -> A2aResult<RemoteA2aSummary> {
        if config.name.trim().is_empty() {
            return Err(A2aError::InvalidParams(
                "remote agent name cannot be empty".to_owned(),
            ));
        }
        validate_a2a_url(&config.base_url, config.allow_private_urls)?;
        config.namespace = normalize_namespace(&config.namespace);

        let card = transport.fetch_agent_card().await?;

        let capabilities = card
            .skills
            .iter()
            .map(|s| CapabilitySpec {
                name: format!("a2a.{}.{}", config.name, s.id),
                description: s.description.clone(),
                input_schema_id: 0,
                output_schema_id: 0,
            })
            .collect();

        let mut metadata = BTreeMap::new();
        metadata.insert("kind".to_owned(), "a2a-remote".to_owned());
        metadata.insert("a2a_remote_name".to_owned(), config.name.clone());
        metadata.insert("base_url".to_owned(), config.base_url.clone());

        let auth_token = config.auth_token.take();
        let remote = SavedRemote {
            registration: Uuid::now_v7(),
            config,
            auth_token,
            card,
        };
        let name = remote.config.name.clone();
        self.remotes
            .change(|all| {
                all.insert(name.clone(), remote.clone());
                Ok(())
            })
            .await?;
        self.connections()
            .insert(name, (remote.registration, transport));

        // If this fails, the caller registers again and repeats both steps.
        self.agent_registry
            .register_permanent(AgentCard {
                agent_id: remote.bridged_agent_id(),
                namespace: remote.config.namespace.clone(),
                name: remote.card.name.clone(),
                version: if remote.card.version.is_empty() {
                    A2A_PROTOCOL_VERSION.to_owned()
                } else {
                    remote.card.version.clone()
                },
                model: "a2a-federated".to_owned(),
                capabilities,
                max_concurrency: 64,
                in_flight: 0,
                heartbeat_ttl_ms: 0,
                last_heartbeat_ns: now_ns(),
                metadata,
            })
            .await?;
        Ok(remote.summary())
    }

    /// Unregisters a federated remote A2A agent and removes it from [`AgentRegistry`]. Returns
    /// whether it was registered.
    ///
    /// # Errors
    /// Fails if the change cannot be saved.
    pub async fn unregister(&self, name: &str) -> A2aResult<bool> {
        let Some(remote) = self.remotes.get(name) else {
            return Ok(false);
        };
        self.agent_registry
            .deregister(&remote.config.namespace, &remote.bridged_agent_id())
            .await?;
        let removed = self
            .remotes
            .change(|all| Ok(all.remove(name).is_some()))
            .await?;
        self.connections().remove(name);
        Ok(removed)
    }

    /// Lists all federated remote A2A agents.
    #[must_use]
    pub fn list(&self) -> Vec<RemoteA2aSummary> {
        let mut list: Vec<RemoteA2aSummary> = self
            .remotes
            .read(|all| all.values().map(SavedRemote::summary).collect());
        list.sort_by(|a, b| a.name.cmp(&b.name));
        list
    }

    /// Dispatches a `SendMessage` request to a federated remote A2A agent by logical name.
    ///
    /// # Errors
    /// Returns [`A2aError::Remote`] if the remote agent is not registered or fails.
    pub async fn send_to_remote(
        &self,
        remote_name: &str,
        params: SendMessageParams,
    ) -> A2aResult<A2aTask> {
        let remote = self
            .remotes
            .get(remote_name)
            .ok_or_else(|| A2aError::Remote {
                agent: remote_name.to_owned(),
                message: "remote A2A agent not registered".to_owned(),
            })?;
        self.connect(&remote)?.send_message(params).await
    }

    /// Returns the number of federated remote A2A agents.
    #[must_use]
    pub fn count(&self) -> usize {
        self.remotes.read(HashMap::len)
    }
}
