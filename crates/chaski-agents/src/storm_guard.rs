//! Event Storm Prevention & Multi-Agent Causal Cycle Detection.
//!
//! In Event-Driven Agentic Architectures (EDAA), autonomous agents react to events and emit new
//! events. Without causal cycle prevention, indirect loops (`agent-a -> agent-b -> agent-c -> agent-a`)
//! or fan-out storms can burn unbounded LLM token budgets and saturate the broker even when every
//! emitted event carries a fresh `event_id`.
//!
//! [`EventStormGuard`] tracks per-`(namespace, correlation_id)` causal graphs and enforces:
//! 1. **Maximum causal hop depth** (`max_hop_depth`),
//! 2. **Agent-topic cycle detection** (`max_agent_topic_revisits`), and
//! 3. **Correlation fan-out / amplification cap** (`max_events_per_correlation`).
//!
//! Blocked events return [`StormVerdict::Quarantined`] with the reconstructed `cycle_path` so
//! callers can route them to a Semantic Dead Letter Queue for human/governance review.

use std::collections::HashMap;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

/// Configuration limits enforced by [`EventStormGuard`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StormGuardConfig {
    /// Maximum allowed causal hop depth within a correlation tree (default: `12`).
    pub max_hop_depth: u32,
    /// Maximum times the same `(agent_id, topic)` pair may emit within one correlation (default: `1`).
    pub max_agent_topic_revisits: u32,
    /// Maximum total events allowed under a single `correlation_id` (default: `64`).
    pub max_events_per_correlation: u32,
}

impl Default for StormGuardConfig {
    fn default() -> Self {
        Self {
            max_hop_depth: 12,
            max_agent_topic_revisits: 1,
            max_events_per_correlation: 64,
        }
    }
}

/// Event metadata submitted to [`EventStormGuard::check_and_record`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CausalEventStep {
    /// Tenant namespace.
    pub namespace: String,
    /// Root workflow/conversation correlation ID.
    pub correlation_id: String,
    /// Unique ID of this event.
    pub event_id: String,
    /// Producing agent ID (e.g. `"agent:pricing"`).
    pub agent_id: String,
    /// Target topic / stream name (e.g. `"orders.updated"`).
    pub topic: String,
    /// Optional causal hop depth supplied by caller (if 0, inferred from correlation history).
    #[serde(default)]
    pub hop_depth: u32,
    /// Optional estimated LLM token cost if this event were allowed to trigger downstream agents.
    #[serde(default)]
    pub estimated_downstream_tokens: u64,
}

/// Reason why an event was quarantined by [`EventStormGuard`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StormViolationKind {
    /// Causal hop depth exceeded `max_hop_depth`.
    HopDepthExceeded,
    /// Same `(agent_id, topic)` revisited in a cycle within the same correlation.
    AgentTopicCycle,
    /// Total event amplification under `correlation_id` exceeded `max_events_per_correlation`.
    FanOutAmplification,
}

/// Verdict returned for each checked event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "verdict", rename_all = "snake_case")]
pub enum StormVerdict {
    /// Event is safe to publish and deliver.
    Allowed {
        /// Effective causal hop depth recorded.
        hop_depth: u32,
        /// Total events recorded under this correlation so far.
        correlation_events: u32,
    },
    /// Event is part of a detected cycle or storm and must be quarantined (DLQ).
    Quarantined {
        /// Violation classification.
        violation: StormViolationKind,
        /// Human-readable explanation.
        reason: String,
        /// Reconstructed causal trace (`agent@topic` steps) leading to the violation.
        cycle_path: Vec<String>,
    },
}

/// Cumulative metrics for [`EventStormGuard`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StormGuardStats {
    /// Active `(namespace, correlation_id)` trees tracked.
    pub active_correlations: usize,
    /// Total events inspected.
    pub total_checked: u64,
    /// Events allowed through.
    pub allowed: u64,
    /// Events quarantined due to cycles, hop depth, or fan-out storms.
    pub quarantined: u64,
    /// Estimated downstream LLM tokens saved by halting runaway loops.
    pub tokens_saved: u64,
}

#[derive(Debug, Default)]
struct CorrelationState {
    total_events: u32,
    max_hop_seen: u32,
    agent_topic_counts: HashMap<(String, String), u32>,
    trace: Vec<String>,
}

/// Multi-agent causal cycle and event-storm prevention guard.
#[derive(Debug)]
pub struct EventStormGuard {
    config: StormGuardConfig,
    correlations: RwLock<HashMap<(String, String), CorrelationState>>,
    total_checked: AtomicU64,
    allowed: AtomicU64,
    quarantined: AtomicU64,
    tokens_saved: AtomicU64,
}

impl Default for EventStormGuard {
    fn default() -> Self {
        Self::new(StormGuardConfig::default())
    }
}

impl EventStormGuard {
    /// Creates a new [`EventStormGuard`] with the given [`StormGuardConfig`].
    #[must_use]
    pub fn new(config: StormGuardConfig) -> Self {
        Self {
            config,
            correlations: RwLock::new(HashMap::new()),
            total_checked: AtomicU64::new(0),
            allowed: AtomicU64::new(0),
            quarantined: AtomicU64::new(0),
            tokens_saved: AtomicU64::new(0),
        }
    }

    /// Evaluates a [`CausalEventStep`] against the correlation's causal history.
    pub fn check_and_record(&self, step: &CausalEventStep) -> StormVerdict {
        self.total_checked.fetch_add(1, Ordering::Relaxed);
        let mut guard = self
            .correlations
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (step.namespace.clone(), step.correlation_id.clone());
        let state = guard.entry(key).or_default();

        let effective_hop = if step.hop_depth > 0 {
            step.hop_depth
        } else {
            state.max_hop_seen.saturating_add(1)
        };
        let step_label = format!("{}@{}", step.agent_id, step.topic);

        // 1. Check hop depth limit.
        if effective_hop > self.config.max_hop_depth {
            let mut cycle_path = state.trace.clone();
            cycle_path.push(step_label);
            self.quarantined.fetch_add(1, Ordering::Relaxed);
            self.tokens_saved
                .fetch_add(step.estimated_downstream_tokens, Ordering::Relaxed);
            return StormVerdict::Quarantined {
                violation: StormViolationKind::HopDepthExceeded,
                reason: format!(
                    "causal hop depth {effective_hop} exceeded limit {}",
                    self.config.max_hop_depth
                ),
                cycle_path,
            };
        }

        // 2. Check (agent_id, topic) cycle revisit limit.
        let pair = (step.agent_id.clone(), step.topic.clone());
        let prior_visits = state.agent_topic_counts.get(&pair).copied().unwrap_or(0);
        if prior_visits >= self.config.max_agent_topic_revisits {
            let mut cycle_path = state.trace.clone();
            cycle_path.push(step_label);
            self.quarantined.fetch_add(1, Ordering::Relaxed);
            self.tokens_saved
                .fetch_add(step.estimated_downstream_tokens, Ordering::Relaxed);
            return StormVerdict::Quarantined {
                violation: StormViolationKind::AgentTopicCycle,
                reason: format!(
                    "agent '{}' revisited topic '{}' {} time(s) in correlation '{}' (limit: {})",
                    step.agent_id,
                    step.topic,
                    prior_visits.saturating_add(1),
                    step.correlation_id,
                    self.config.max_agent_topic_revisits
                ),
                cycle_path,
            };
        }

        // 3. Check total correlation fan-out amplification limit.
        if state.total_events >= self.config.max_events_per_correlation {
            let mut cycle_path = state.trace.clone();
            cycle_path.push(step_label);
            self.quarantined.fetch_add(1, Ordering::Relaxed);
            self.tokens_saved
                .fetch_add(step.estimated_downstream_tokens, Ordering::Relaxed);
            return StormVerdict::Quarantined {
                violation: StormViolationKind::FanOutAmplification,
                reason: format!(
                    "correlation '{}' exceeded max_events_per_correlation ({})",
                    step.correlation_id, self.config.max_events_per_correlation
                ),
                cycle_path,
            };
        }

        // Safe: record causal step.
        state.total_events = state.total_events.saturating_add(1);
        state.max_hop_seen = state.max_hop_seen.max(effective_hop);
        *state.agent_topic_counts.entry(pair).or_insert(0) += 1;
        if state.trace.len() < 64 {
            state.trace.push(step_label);
        }

        self.allowed.fetch_add(1, Ordering::Relaxed);
        StormVerdict::Allowed {
            hop_depth: effective_hop,
            correlation_events: state.total_events,
        }
    }

    /// Returns cumulative operational metrics.
    #[must_use]
    pub fn stats(&self) -> StormGuardStats {
        let active_correlations = self
            .correlations
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len();
        StormGuardStats {
            active_correlations,
            total_checked: self.total_checked.load(Ordering::Relaxed),
            allowed: self.allowed.load(Ordering::Relaxed),
            quarantined: self.quarantined.load(Ordering::Relaxed),
            tokens_saved: self.tokens_saved.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn halts_indirect_agent_topic_cycle_and_records_trace() {
        let guard = EventStormGuard::default();

        // Step 1: agent-a emits orders.updated
        let v1 = guard.check_and_record(&CausalEventStep {
            namespace: "default".to_owned(),
            correlation_id: "corr-42".to_owned(),
            event_id: "e1".to_owned(),
            agent_id: "agent-a".to_owned(),
            topic: "orders.updated".to_owned(),
            hop_depth: 1,
            estimated_downstream_tokens: 2000,
        });
        assert!(matches!(v1, StormVerdict::Allowed { hop_depth: 1, .. }));

        // Step 2: agent-b emits inventory.checked
        let v2 = guard.check_and_record(&CausalEventStep {
            namespace: "default".to_owned(),
            correlation_id: "corr-42".to_owned(),
            event_id: "e2".to_owned(),
            agent_id: "agent-b".to_owned(),
            topic: "inventory.checked".to_owned(),
            hop_depth: 2,
            estimated_downstream_tokens: 2000,
        });
        assert!(matches!(v2, StormVerdict::Allowed { hop_depth: 2, .. }));

        // Step 3: agent-a loops back and emits orders.updated again -> QUARANTINED!
        let v3 = guard.check_and_record(&CausalEventStep {
            namespace: "default".to_owned(),
            correlation_id: "corr-42".to_owned(),
            event_id: "e3".to_owned(),
            agent_id: "agent-a".to_owned(),
            topic: "orders.updated".to_owned(),
            hop_depth: 3,
            estimated_downstream_tokens: 4500,
        });
        match v3 {
            StormVerdict::Quarantined {
                violation,
                cycle_path,
                ..
            } => {
                assert_eq!(violation, StormViolationKind::AgentTopicCycle);
                assert_eq!(
                    cycle_path,
                    vec![
                        "agent-a@orders.updated",
                        "agent-b@inventory.checked",
                        "agent-a@orders.updated",
                    ]
                );
            }
            StormVerdict::Allowed { .. } => panic!("expected quarantine on indirect cycle"),
        }

        let stats = guard.stats();
        assert_eq!(stats.total_checked, 3);
        assert_eq!(stats.allowed, 2);
        assert_eq!(stats.quarantined, 1);
        assert_eq!(stats.tokens_saved, 4500);
    }
}
