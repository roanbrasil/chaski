//! Agent Registry, Capability-Based Router, and pluggable [`SemanticRouter`] trait.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use chaski_core::{normalize_namespace, now_ns};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use crate::error::{AgentError, AgentResult};

/// Capability advertised by an agent in its [`AgentCard`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilitySpec {
    /// Capability identifier (e.g. `"invoice.audit"`, `"code.review"`).
    pub name: String,
    /// Human-readable description (used by semantic routers and UI).
    #[serde(default)]
    pub description: String,
    /// Optional Schema Registry ID for input payloads.
    #[serde(default)]
    pub input_schema_id: u32,
    /// Optional Schema Registry ID for output payloads.
    #[serde(default)]
    pub output_schema_id: u32,
}

/// Registration card describing an agent's identity, capabilities, health, and concurrency.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentCard {
    /// Unique agent ID within its namespace.
    pub agent_id: String,
    /// Tenant namespace.
    #[serde(default = "default_ns")]
    pub namespace: String,
    /// Human-readable display name.
    #[serde(default)]
    pub name: String,
    /// Semantic version of the agent.
    #[serde(default = "default_version")]
    pub version: String,
    /// Backing LLM model name (e.g. `"claude-sonnet-4"`, `"llama3.3:70b"`).
    #[serde(default)]
    pub model: String,
    /// Advertised capabilities.
    #[serde(default)]
    pub capabilities: Vec<CapabilitySpec>,
    /// Maximum concurrent tasks this agent can handle.
    #[serde(default = "default_concurrency")]
    pub max_concurrency: u32,
    /// Current in-flight tasks assigned to this agent.
    #[serde(default)]
    pub in_flight: u32,
    /// Heartbeat TTL in milliseconds before the agent is marked unhealthy.
    #[serde(default = "default_ttl")]
    pub heartbeat_ttl_ms: u64,
    /// Last heartbeat timestamp in nanoseconds since Unix epoch.
    #[serde(default)]
    pub last_heartbeat_ns: i64,
    /// Arbitrary metadata labels.
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

fn default_ns() -> String {
    "default".to_owned()
}

fn default_version() -> String {
    "0.1.0".to_owned()
}

const fn default_concurrency() -> u32 {
    8
}

const fn default_ttl() -> u64 {
    30_000
}

impl AgentCard {
    /// Returns `true` if the agent's last heartbeat is within `heartbeat_ttl_ms` of `current_ns`.
    #[must_use]
    pub fn is_healthy(&self, current_ns: i64) -> bool {
        if self.heartbeat_ttl_ms == 0 {
            return true;
        }
        let ttl_ns =
            i64::try_from(self.heartbeat_ttl_ms.saturating_mul(1_000_000)).unwrap_or(i64::MAX);
        current_ns.saturating_sub(self.last_heartbeat_ns) <= ttl_ns
    }

    /// Returns `true` if the agent has available concurrency capacity.
    #[must_use]
    pub const fn has_capacity(&self) -> bool {
        self.in_flight < self.max_concurrency
    }
}

/// Strategy used by [`AgentRegistry::route_capability`] to pick among eligible agents.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoutingStrategy {
    /// Pick the healthy agent with the lowest `in_flight / max_concurrency` utilization.
    #[default]
    LeastLoaded,
    /// Distribute evenly via atomic round-robin.
    RoundRobin,
    /// Deterministically pick an agent based on `task_id` (falls back to least-loaded).
    StickyByTask,
}

/// Optional plugin trait for embedding/semantic-based capability routing.
#[async_trait]
pub trait SemanticRouter: Send + Sync {
    /// Selects the best `agent_id` from `candidates` for a natural-language `intent`.
    async fn select_agent(&self, intent: &str, candidates: &[AgentCard]) -> Option<String>;
}

/// In-memory + thread-safe Agent Registry and Capability Router.
pub struct AgentRegistry {
    agents: RwLock<HashMap<(String, String), AgentCard>>,
    rr: AtomicUsize,
    semantic_router: RwLock<Option<Arc<dyn SemanticRouter>>>,
}

impl std::fmt::Debug for AgentRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentRegistry").finish_non_exhaustive()
    }
}

impl Default for AgentRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl AgentRegistry {
    /// Creates an empty [`AgentRegistry`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            agents: RwLock::new(HashMap::new()),
            rr: AtomicUsize::new(0),
            semantic_router: RwLock::new(None),
        }
    }

    /// Attaches an optional [`SemanticRouter`] plugin.
    pub async fn set_semantic_router(&self, router: Arc<dyn SemanticRouter>) {
        let mut guard = self.semantic_router.write().await;
        *guard = Some(router);
    }

    /// Registers or updates an [`AgentCard`], stamping its current heartbeat.
    pub async fn register(&self, mut card: AgentCard) -> AgentCard {
        card.namespace = normalize_namespace(&card.namespace);
        if card.max_concurrency == 0 {
            card.max_concurrency = default_concurrency();
        }
        if card.heartbeat_ttl_ms == 0 {
            card.heartbeat_ttl_ms = default_ttl();
        }
        card.last_heartbeat_ns = now_ns();
        let key = (card.namespace.clone(), card.agent_id.clone());
        let mut map = self.agents.write().await;
        map.insert(key, card.clone());
        card
    }

    /// Refreshes an agent's heartbeat timestamp and optional `in_flight` count.
    ///
    /// # Errors
    /// Returns [`AgentError::AgentNotFound`] if the agent is not registered.
    pub async fn heartbeat(
        &self,
        namespace: &str,
        agent_id: &str,
        in_flight: Option<u32>,
    ) -> AgentResult<AgentCard> {
        let ns = normalize_namespace(namespace);
        let mut map = self.agents.write().await;
        let card = map
            .get_mut(&(ns, agent_id.to_owned()))
            .ok_or_else(|| AgentError::AgentNotFound(agent_id.to_owned()))?;
        card.last_heartbeat_ns = now_ns();
        if let Some(count) = in_flight {
            card.in_flight = count;
        }
        Ok(card.clone())
    }

    /// Removes an agent from the registry.
    pub async fn deregister(&self, namespace: &str, agent_id: &str) -> bool {
        let ns = normalize_namespace(namespace);
        let mut map = self.agents.write().await;
        map.remove(&(ns, agent_id.to_owned())).is_some()
    }

    /// Lists all registered agents in `namespace` (empty string lists all namespaces).
    pub async fn list(&self, namespace: &str) -> Vec<AgentCard> {
        let map = self.agents.read().await;
        let mut list: Vec<AgentCard> = map
            .values()
            .filter(|a| namespace.is_empty() || a.namespace == namespace)
            .cloned()
            .collect();
        list.sort_by(|a, b| a.agent_id.cmp(&b.agent_id));
        list
    }

    /// Routes a `capability` request to a healthy agent with available capacity,
    /// incrementing its `in_flight` slot count atomically.
    ///
    /// # Errors
    /// Returns [`AgentError::NoHealthyAgent`] if no eligible agent exists.
    pub async fn route_capability(
        &self,
        namespace: &str,
        capability: &str,
        task_id: Option<&str>,
        strategy: RoutingStrategy,
    ) -> AgentResult<AgentCard> {
        let ns = normalize_namespace(namespace);
        let current_ns = now_ns();

        let mut map = self.agents.write().await;
        let mut eligible: Vec<String> = map
            .values()
            .filter(|a| {
                a.namespace == ns
                    && a.is_healthy(current_ns)
                    && a.has_capacity()
                    && a.capabilities.iter().any(|c| c.name == capability)
            })
            .map(|a| a.agent_id.clone())
            .collect();
        eligible.sort();

        if eligible.is_empty() {
            return Err(AgentError::NoHealthyAgent(capability.to_owned()));
        }

        let chosen_id = match strategy {
            RoutingStrategy::LeastLoaded => eligible
                .iter()
                .min_by_key(|id| {
                    let a = &map[&(ns.clone(), (*id).clone())];
                    // Scale utilization to permille to avoid floats.
                    u64::from(a.in_flight) * 1000 / u64::from(a.max_concurrency.max(1))
                })
                .cloned(),
            RoutingStrategy::RoundRobin => {
                let idx = self.rr.fetch_add(1, Ordering::Relaxed) % eligible.len();
                Some(eligible[idx].clone())
            }
            RoutingStrategy::StickyByTask => {
                if let Some(tid) = task_id {
                    let hash: usize = tid.bytes().fold(0usize, |acc, b| {
                        acc.wrapping_mul(31).wrapping_add(usize::from(b))
                    });
                    Some(eligible[hash % eligible.len()].clone())
                } else {
                    Some(eligible[0].clone())
                }
            }
        }
        .ok_or_else(|| AgentError::NoHealthyAgent(capability.to_owned()))?;

        let card = map
            .get_mut(&(ns, chosen_id.clone()))
            .ok_or(AgentError::AgentNotFound(chosen_id))?;
        card.in_flight = card.in_flight.saturating_add(1);
        Ok(card.clone())
    }

    /// Routes using the attached [`SemanticRouter`] plugin against all healthy agents with capacity.
    ///
    /// # Errors
    /// Returns [`AgentError::NoHealthyAgent`] if no semantic router is installed or no match found.
    pub async fn route_semantic(&self, namespace: &str, intent: &str) -> AgentResult<AgentCard> {
        let router = self.semantic_router.read().await.clone();
        let Some(router) = router else {
            return Err(AgentError::NoHealthyAgent(format!(
                "no semantic router configured for intent '{intent}'"
            )));
        };

        let ns = normalize_namespace(namespace);
        let current_ns = now_ns();
        let candidates: Vec<AgentCard> = {
            let map = self.agents.read().await;
            map.values()
                .filter(|a| a.namespace == ns && a.is_healthy(current_ns) && a.has_capacity())
                .cloned()
                .collect()
        };

        let Some(chosen_id) = router.select_agent(intent, &candidates).await else {
            return Err(AgentError::NoHealthyAgent(intent.to_owned()));
        };

        let mut map = self.agents.write().await;
        let card = map
            .get_mut(&(ns, chosen_id.clone()))
            .ok_or(AgentError::AgentNotFound(chosen_id))?;
        card.in_flight = card.in_flight.saturating_add(1);
        Ok(card.clone())
    }

    /// Releases one in-flight concurrency slot for `(namespace, agent_id)`.
    pub async fn release_slot(&self, namespace: &str, agent_id: &str) {
        let ns = normalize_namespace(namespace);
        let mut map = self.agents.write().await;
        if let Some(card) = map.get_mut(&(ns, agent_id.to_owned())) {
            card.in_flight = card.in_flight.saturating_sub(1);
        }
    }
}
