//! Agent Registry, Capability-Based Router, and pluggable [`SemanticRouter`] trait.
//!
//! Agent cards and canary policies are saved. Heartbeats, slots in use and circuit breakers are
//! not: after a restart an agent is routed to again as soon as it reports.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use chaski_core::{BrokerResult, Durable, Registry, normalize_namespace, now_ns};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use crate::error::{AgentError, AgentResult};
use crate::saved::{self, key};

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

/// Circuit breaker state for an individual registered agent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CircuitState {
    /// Normal healthy routing.
    #[default]
    Closed,
    /// Quarantined: skipped by capability and semantic routers until cooldown elapses.
    Open,
    /// Cooldown elapsed: eligible for probe traffic; closes on next success.
    HalfOpen,
}

/// Public telemetry snapshot of an agent's health circuit breaker.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentCircuitSnapshot {
    /// Namespace of the agent.
    pub namespace: String,
    /// Agent ID.
    pub agent_id: String,
    /// Current circuit breaker state (`closed`, `open`, or `half_open`).
    pub state: CircuitState,
    /// Consecutive failures since last success or reset.
    pub consecutive_failures: u32,
    /// Failure count threshold that trips the circuit open.
    pub failure_threshold: u32,
    /// Quarantine cooldown duration in milliseconds.
    pub cooldown_ms: u64,
    /// Timestamp (ns) when the circuit was opened (`0` when closed).
    pub opened_at_ns: i64,
    /// Cumulative failures recorded.
    pub total_failures: u64,
    /// Cumulative successes recorded.
    pub total_successes: u64,
}

#[derive(Debug, Clone)]
struct AgentCircuit {
    state: CircuitState,
    consecutive_failures: u32,
    failure_threshold: u32,
    cooldown_ms: u64,
    opened_at_ns: i64,
    total_failures: u64,
    total_successes: u64,
}

impl Default for AgentCircuit {
    fn default() -> Self {
        Self {
            state: CircuitState::Closed,
            consecutive_failures: 0,
            failure_threshold: 3,
            cooldown_ms: 30_000,
            opened_at_ns: 0,
            total_failures: 0,
            total_successes: 0,
        }
    }
}

impl AgentCircuit {
    fn effective_state(&mut self, current_ns: i64) -> CircuitState {
        if self.state == CircuitState::Open {
            let cooldown_ns = i64::try_from(self.cooldown_ms)
                .unwrap_or(30_000)
                .saturating_mul(1_000_000);
            if current_ns.saturating_sub(self.opened_at_ns) >= cooldown_ns {
                self.state = CircuitState::HalfOpen;
            }
        }
        self.state
    }

    fn snapshot(&mut self, ns: &str, agent_id: &str, current_ns: i64) -> AgentCircuitSnapshot {
        let state = self.effective_state(current_ns);
        AgentCircuitSnapshot {
            namespace: ns.to_owned(),
            agent_id: agent_id.to_owned(),
            state,
            consecutive_failures: self.consecutive_failures,
            failure_threshold: self.failure_threshold,
            cooldown_ms: self.cooldown_ms,
            opened_at_ns: self.opened_at_ns,
            total_failures: self.total_failures,
            total_successes: self.total_successes,
        }
    }
}

/// Weighted canary / A/B traffic-splitting policy by agent `version` for a capability.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanaryPolicy {
    /// Tenant namespace (defaults to `"default"`).
    #[serde(default = "default_ns")]
    pub namespace: String,
    /// Target capability name (e.g. `"support.triage"`).
    pub capability: String,
    /// Map of agent `version` -> relative traffic weight (e.g. `{"1.0.0": 80, "2.0.0-canary": 20}`).
    pub version_weights: BTreeMap<String, u32>,
}

/// Thread-safe Agent Registry and Capability Router.
pub struct AgentRegistry {
    agents: Registry<AgentCard>,
    circuits: RwLock<HashMap<(String, String), AgentCircuit>>,
    canaries: Registry<CanaryPolicy>,
    rr: AtomicUsize,
    canary_tick: AtomicUsize,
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
            agents: Registry::default(),
            circuits: RwLock::new(HashMap::new()),
            canaries: Registry::default(),
            rr: AtomicUsize::new(0),
            canary_tick: AtomicUsize::new(0),
            semantic_router: RwLock::new(None),
        }
    }

    /// Restores the agent cards saved in `agents` and the policies in `canaries`, and keeps them
    /// up to date. A restored agent is unhealthy until its next heartbeat.
    ///
    /// # Errors
    /// Returns [`chaski_core::BrokerError::ControlPlane`] if saved records cannot be read.
    pub fn with_durable(mut self, agents: Durable, canaries: Durable) -> BrokerResult<Self> {
        self.agents = Registry::open(agents)?;
        self.canaries = Registry::open(canaries)?;
        self.agents.update(|agents| {
            for card in agents.values_mut() {
                card.last_heartbeat_ns = 0;
                card.in_flight = 0;
            }
        });
        Ok(self)
    }

    /// Attaches an optional [`SemanticRouter`] plugin.
    pub async fn set_semantic_router(&self, router: Arc<dyn SemanticRouter>) {
        let mut guard = self.semantic_router.write().await;
        *guard = Some(router);
    }

    /// Registers or updates an [`AgentCard`], stamping its current heartbeat.
    ///
    /// # Errors
    /// Returns [`AgentError::Broker`] if the card cannot be saved.
    pub async fn register(&self, mut card: AgentCard) -> AgentResult<AgentCard> {
        if card.heartbeat_ttl_ms == 0 {
            card.heartbeat_ttl_ms = default_ttl();
        }
        self.save(card).await
    }

    /// Registers an agent that sends no heartbeats and counts as healthy while it is registered,
    /// such as an upstream server.
    ///
    /// # Errors
    /// Returns [`AgentError::Broker`] if the card cannot be saved.
    pub async fn register_permanent(&self, mut card: AgentCard) -> AgentResult<AgentCard> {
        card.heartbeat_ttl_ms = 0;
        self.save(card).await
    }

    async fn save(&self, mut card: AgentCard) -> AgentResult<AgentCard> {
        card.namespace = normalize_namespace(&card.namespace);
        if card.max_concurrency == 0 {
            card.max_concurrency = default_concurrency();
        }
        let key = key(&card.namespace, &card.agent_id);
        let lasting = |card: &AgentCard| AgentCard {
            in_flight: 0,
            last_heartbeat_ns: 0,
            ..card.clone()
        };
        let definition = lasting(&card);
        // An agent that starts again usually registers the same card.
        if self.agents.get(&key).as_ref().map(lasting).as_ref() == Some(&definition) {
            self.agents.ready_leader().await?;
        } else {
            saved::change(&self.agents, |agents| {
                agents.insert(key.clone(), definition);
                Ok(())
            })
            .await?;
        }
        card.last_heartbeat_ns = now_ns();
        self.agents.note(&key, |saved| saved.clone_from(&card));
        Ok(card)
    }

    /// Refreshes an agent's heartbeat timestamp and optional `in_flight` count.
    ///
    /// # Errors
    /// Returns [`AgentError::AgentNotFound`] if the agent is not registered, and
    /// [`AgentError::Broker`] on a member of a cluster that does not lead.
    pub async fn heartbeat(
        &self,
        namespace: &str,
        agent_id: &str,
        in_flight: Option<u32>,
    ) -> AgentResult<AgentCard> {
        // Only the leader hands out work, so it has to know which agents are alive.
        self.agents.ready_leader().await?;
        let key = key(&normalize_namespace(namespace), agent_id);
        self.agents.update(|agents| {
            let card = agents
                .get_mut(&key)
                .ok_or_else(|| AgentError::AgentNotFound(agent_id.to_owned()))?;
            card.last_heartbeat_ns = now_ns();
            if let Some(count) = in_flight {
                card.in_flight = count;
            }
            Ok(card.clone())
        })
    }

    /// Removes an agent from the registry. Returns whether it was registered.
    ///
    /// # Errors
    /// Returns [`AgentError::Broker`] if the change cannot be saved.
    pub async fn deregister(&self, namespace: &str, agent_id: &str) -> AgentResult<bool> {
        let key = key(&normalize_namespace(namespace), agent_id);
        saved::change(&self.agents, |agents| Ok(agents.remove(&key).is_some())).await
    }

    /// Lists all registered agents in `namespace` (empty string lists all namespaces).
    #[must_use]
    pub fn list(&self, namespace: &str) -> Vec<AgentCard> {
        let mut list: Vec<AgentCard> = self.agents.read(|agents| {
            let here = |a: &&AgentCard| namespace.is_empty() || a.namespace == namespace;
            agents.values().filter(here).cloned().collect()
        });
        list.sort_by(|a, b| a.agent_id.cmp(&b.agent_id));
        list
    }

    /// Routes a `capability` request to a healthy agent with available capacity,
    /// incrementing its `in_flight` slot count atomically.
    ///
    /// # Errors
    /// Returns [`AgentError::NoHealthyAgent`] if no eligible agent exists.
    #[allow(clippy::too_many_lines)]
    pub async fn route_capability(
        &self,
        namespace: &str,
        capability: &str,
        task_id: Option<&str>,
        strategy: RoutingStrategy,
    ) -> AgentResult<AgentCard> {
        let ns = normalize_namespace(namespace);
        let current_ns = now_ns();

        let canary_policy = self.canaries.get(&key(&ns, capability));
        let mut circuits = self.circuits.write().await;
        self.agents.update(|map| {
            let mut eligible: Vec<String> = map
                .values()
                .filter(|a| {
                    let circuit_ok = circuits
                        .get_mut(&(a.namespace.clone(), a.agent_id.clone()))
                        .is_none_or(|c| c.effective_state(current_ns) != CircuitState::Open);
                    a.namespace == ns
                        && a.is_healthy(current_ns)
                        && a.has_capacity()
                        && circuit_ok
                        && a.capabilities.iter().any(|c| c.name == capability)
                })
                .map(|a| a.agent_id.clone())
                .collect();
            eligible.sort();

            if eligible.is_empty() {
                return Err(AgentError::NoHealthyAgent(capability.to_owned()));
            }

            // Apply weighted canary / A/B version splitting if configured for `(ns, capability)`.
            if let Some(policy) = canary_policy {
                let mut active_buckets: Vec<(String, u32)> = policy
                    .version_weights
                    .iter()
                    .filter(|(ver, weight)| {
                        **weight > 0
                            && eligible.iter().any(|id| {
                                map.get(&key(&ns, id))
                                    .is_some_and(|card| card.version == **ver)
                            })
                    })
                    .map(|(ver, weight)| (ver.clone(), *weight))
                    .collect();

                if !active_buckets.is_empty() {
                    let g = active_buckets
                        .iter()
                        .fold(0u32, |acc, (_, w)| gcd_u32(acc, *w))
                        .max(1);
                    for (_, w) in &mut active_buckets {
                        *w /= g;
                    }
                    let total_weight: usize = active_buckets
                        .iter()
                        .map(|(_, w)| usize::try_from(*w).unwrap_or(1))
                        .sum();
                    if total_weight > 0 {
                        let mut ticket =
                            self.canary_tick.fetch_add(1, Ordering::Relaxed) % total_weight;
                        let mut selected_ver = active_buckets[0].0.clone();
                        for (ver, w) in &active_buckets {
                            let w_usize = usize::try_from(*w).unwrap_or(1);
                            if ticket < w_usize {
                                selected_ver.clone_from(ver);
                                break;
                            }
                            ticket -= w_usize;
                        }
                        eligible.retain(|id| {
                            map.get(&key(&ns, id))
                                .is_some_and(|card| card.version == selected_ver)
                        });
                    }
                }
            }

            let chosen_id = match strategy {
                RoutingStrategy::LeastLoaded => eligible
                    .iter()
                    .min_by_key(|id| {
                        let a = &map[&key(&ns, id)];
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
                .get_mut(&key(&ns, &chosen_id))
                .ok_or(AgentError::AgentNotFound(chosen_id))?;
            card.in_flight = card.in_flight.saturating_add(1);
            Ok(card.clone())
        })
    }

    /// List currently available candidates without reserving a task slot.
    pub async fn semantic_candidates(&self, namespace: &str) -> Vec<AgentCard> {
        let ns = normalize_namespace(namespace);
        let current_ns = now_ns();
        let mut circuits = self.circuits.write().await;
        self.agents.read(|map| {
            map.values()
                .filter(|a| a.namespace == ns)
                .filter(|a| {
                    let circuit_ok = circuits
                        .get_mut(&(a.namespace.clone(), a.agent_id.clone()))
                        .is_none_or(|c| c.effective_state(current_ns) != CircuitState::Open);
                    a.is_healthy(current_ns) && a.has_capacity() && circuit_ok
                })
                .cloned()
                .collect()
        })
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
        let candidates = self.semantic_candidates(&ns).await;
        let Some(chosen_id) = router.select_agent(intent, &candidates).await else {
            return Err(AgentError::NoHealthyAgent(intent.to_owned()));
        };

        let mut circuits = self.circuits.write().await;
        self.agents.update(|map| {
            let card = map
                .get_mut(&key(&ns, &chosen_id))
                .ok_or_else(|| AgentError::AgentNotFound(chosen_id.clone()))?;
            let now = now_ns();
            if !candidates.iter().any(|c| c.agent_id == chosen_id)
                || !card.has_capacity()
                || !card.is_healthy(now)
                || circuits
                    .get_mut(&(ns.clone(), chosen_id.clone()))
                    .is_some_and(|c| c.effective_state(now) == CircuitState::Open)
            {
                return Err(AgentError::NoHealthyAgent(intent.to_owned()));
            }
            card.in_flight = card.in_flight.saturating_add(1);
            Ok(card.clone())
        })
    }

    /// Releases one in-flight concurrency slot for `(namespace, agent_id)`.
    pub fn release_slot(&self, namespace: &str, agent_id: &str) {
        let key = key(&normalize_namespace(namespace), agent_id);
        self.agents.note(&key, |card| {
            card.in_flight = card.in_flight.saturating_sub(1);
        });
    }

    /// Records a failed execution for `(namespace, agent_id)` and trips its circuit open once
    /// `consecutive_failures >= threshold`.
    ///
    /// # Errors
    /// Returns [`AgentError::AgentNotFound`] if the agent is not registered.
    pub async fn record_failure(
        &self,
        namespace: &str,
        agent_id: &str,
        threshold: Option<u32>,
        cooldown_ms: Option<u64>,
    ) -> AgentResult<AgentCircuitSnapshot> {
        let ns = normalize_namespace(namespace);
        let key = (ns.clone(), agent_id.to_owned());
        if self.agents.get(&saved::key(&ns, agent_id)).is_none() {
            return Err(AgentError::AgentNotFound(agent_id.to_owned()));
        }
        let now = now_ns();
        let mut circuits = self.circuits.write().await;
        let circuit = circuits.entry(key).or_default();
        if let Some(t) = threshold
            && t > 0
        {
            circuit.failure_threshold = t;
        }
        if let Some(c) = cooldown_ms
            && c > 0
        {
            circuit.cooldown_ms = c;
        }
        circuit.consecutive_failures = circuit.consecutive_failures.saturating_add(1);
        circuit.total_failures = circuit.total_failures.saturating_add(1);
        if circuit.consecutive_failures >= circuit.failure_threshold {
            circuit.state = CircuitState::Open;
            circuit.opened_at_ns = now;
        }
        Ok(circuit.snapshot(&ns, agent_id, now))
    }

    /// Records a successful execution for `(namespace, agent_id)`, closing the circuit if open/half-open.
    ///
    /// # Errors
    /// Returns [`AgentError::AgentNotFound`] if the agent is not registered.
    pub async fn record_success(
        &self,
        namespace: &str,
        agent_id: &str,
    ) -> AgentResult<AgentCircuitSnapshot> {
        let ns = normalize_namespace(namespace);
        let key = (ns.clone(), agent_id.to_owned());
        if self.agents.get(&saved::key(&ns, agent_id)).is_none() {
            return Err(AgentError::AgentNotFound(agent_id.to_owned()));
        }
        let now = now_ns();
        let mut circuits = self.circuits.write().await;
        let circuit = circuits.entry(key).or_default();
        circuit.consecutive_failures = 0;
        circuit.state = CircuitState::Closed;
        circuit.opened_at_ns = 0;
        circuit.total_successes = circuit.total_successes.saturating_add(1);
        Ok(circuit.snapshot(&ns, agent_id, now))
    }

    /// Manually resets an agent's circuit breaker back to [`CircuitState::Closed`].
    ///
    /// # Errors
    /// Returns [`AgentError::AgentNotFound`] if the agent is not registered.
    pub async fn reset_circuit(
        &self,
        namespace: &str,
        agent_id: &str,
    ) -> AgentResult<AgentCircuitSnapshot> {
        let ns = normalize_namespace(namespace);
        let key = (ns.clone(), agent_id.to_owned());
        if self.agents.get(&saved::key(&ns, agent_id)).is_none() {
            return Err(AgentError::AgentNotFound(agent_id.to_owned()));
        }
        let now = now_ns();
        let mut circuits = self.circuits.write().await;
        let circuit = circuits.entry(key).or_default();
        circuit.consecutive_failures = 0;
        circuit.state = CircuitState::Closed;
        circuit.opened_at_ns = 0;
        Ok(circuit.snapshot(&ns, agent_id, now))
    }

    /// Returns the current circuit breaker snapshot for `(namespace, agent_id)`.
    ///
    /// # Errors
    /// Returns [`AgentError::AgentNotFound`] if the agent is not registered.
    pub async fn circuit_status(
        &self,
        namespace: &str,
        agent_id: &str,
    ) -> AgentResult<AgentCircuitSnapshot> {
        let ns = normalize_namespace(namespace);
        let key = (ns.clone(), agent_id.to_owned());
        if self.agents.get(&saved::key(&ns, agent_id)).is_none() {
            return Err(AgentError::AgentNotFound(agent_id.to_owned()));
        }
        let now = now_ns();
        let mut circuits = self.circuits.write().await;
        let circuit = circuits.entry(key).or_default();
        Ok(circuit.snapshot(&ns, agent_id, now))
    }

    /// Registers or replaces a weighted [`CanaryPolicy`] for `(namespace, capability)`.
    ///
    /// # Errors
    /// Returns [`AgentError::Broker`] if the policy cannot be saved.
    pub async fn set_canary_policy(&self, mut policy: CanaryPolicy) -> AgentResult<CanaryPolicy> {
        policy.namespace = normalize_namespace(&policy.namespace);
        let key = key(&policy.namespace, &policy.capability);
        saved::change(&self.canaries, |all| {
            all.insert(key, policy.clone());
            Ok(policy)
        })
        .await
    }

    /// Lists all configured canary traffic-splitting policies.
    #[must_use]
    pub fn list_canary_policies(&self) -> Vec<CanaryPolicy> {
        let mut list: Vec<CanaryPolicy> = self.canaries.read(|all| all.values().cloned().collect());
        list.sort_by(|a, b| {
            a.namespace
                .cmp(&b.namespace)
                .then_with(|| a.capability.cmp(&b.capability))
        });
        list
    }

    /// Deletes a canary traffic-splitting policy for `(namespace, capability)`. Returns whether it
    /// existed.
    ///
    /// # Errors
    /// Returns [`AgentError::Broker`] if the change cannot be saved.
    pub async fn delete_canary_policy(
        &self,
        namespace: &str,
        capability: &str,
    ) -> AgentResult<bool> {
        let key = key(&normalize_namespace(namespace), capability);
        saved::change(&self.canaries, |all| Ok(all.remove(&key).is_some())).await
    }
}

const fn gcd_u32(mut a: u32, mut b: u32) -> u32 {
    while b != 0 {
        let t = a % b;
        a = b;
        b = t;
    }
    a
}
