//! Schema-Guided Self-Correction / Reflection Loop for malformed agent outputs.
//!
//! When an agent publishes an event to a schema-enforced stream and validation fails,
//! a registered [`ReflectionPolicy`] intercepts the failure and emits a structured
//! `chaski.schema.repair_requested` event to a designated `repair_stream` containing:
//! - The exact schema validation error message
//! - The expected schema definition (when available)
//! - The rejected payload and original event provenance
//! - An incremented `x-chaski-repair-attempt` header
//!
//! Once `max_repair_attempts` is exhausted, the event is permanently parked into the
//! configured `dlq_stream` as `chaski.schema.repair_exhausted` to prevent infinite
//! token-burning self-correction loops.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};

use crate::broker::Broker;
use crate::durable::{Durable, Registry};
use crate::envelope::{normalize_namespace, now_ns};
use crate::error::{BrokerError, BrokerResult};

/// Header carrying the current reflection/repair attempt count.
pub const REPAIR_ATTEMPT_HEADER: &str = "x-chaski-repair-attempt";

/// Event type emitted when a validation failure is routed to the repair stream.
pub const REPAIR_REQUESTED_EVENT_TYPE: &str = "chaski.schema.repair_requested";

/// Event type emitted when `max_repair_attempts` is exhausted and the event is parked in DLQ.
pub const REPAIR_EXHAUSTED_EVENT_TYPE: &str = "chaski.schema.repair_exhausted";

/// Policy configuring automatic schema-guided self-correction for a stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReflectionPolicy {
    /// Namespace of the protected stream (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Name of the schema-enforced source stream.
    pub source_stream: String,
    /// Destination stream where `chaski.schema.repair_requested` events are published.
    pub repair_stream: String,
    /// Maximum number of self-correction attempts before parking into `dlq_stream`.
    #[serde(default = "default_max_repair_attempts")]
    pub max_repair_attempts: u32,
    /// Dead-letter stream when attempts are exhausted (defaults to `<source_stream>.dlq`).
    #[serde(default)]
    pub dlq_stream: String,
}

const fn default_max_repair_attempts() -> u32 {
    3
}

/// Result returned when [`ReflectionGuard::handle_validation_failure`] routes a rejected event.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReflectionOutcome {
    /// Stream where the repair or DLQ event was published.
    pub routed_to: String,
    /// Current repair attempt counter.
    pub attempt: u32,
    /// Configured maximum attempts.
    pub max_repair_attempts: u32,
    /// `true` when attempts were exhausted and the event was parked in the DLQ.
    pub exhausted: bool,
    /// Event ID of the emitted repair or DLQ event.
    pub repair_event_id: String,
    /// Log sequence of the emitted repair or DLQ event.
    pub sequence: u64,
}

/// Engine managing [`ReflectionPolicy`] rules and emitting repair / DLQ events on schema errors.
#[derive(Debug)]
pub struct ReflectionGuard {
    broker: Arc<Broker>,
    policies: Registry<ReflectionPolicy>,
}

/// Where a policy is saved. No two pairs of names share a key.
fn key(namespace: &str, source_stream: &str) -> String {
    serde_json::json!([namespace, source_stream]).to_string()
}

impl ReflectionGuard {
    /// Creates a new [`ReflectionGuard`] backed by `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            policies: Registry::default(),
        }
    }

    /// Restores the policies saved in `durable` and keeps them up to date.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if saved policies cannot be read.
    pub fn with_durable(mut self, durable: Durable) -> BrokerResult<Self> {
        self.policies = Registry::open(durable)?;
        Ok(self)
    }

    /// Registers or replaces a [`ReflectionPolicy`] for `(namespace, source_stream)`.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if `source_stream` or `repair_stream` is empty.
    /// Also fails if the policy cannot be saved.
    pub async fn register_policy(
        &self,
        mut policy: ReflectionPolicy,
    ) -> BrokerResult<ReflectionPolicy> {
        if policy.source_stream.trim().is_empty() {
            return Err(BrokerError::InvalidArgument(
                "source_stream must not be empty".to_owned(),
            ));
        }
        if policy.repair_stream.trim().is_empty() {
            return Err(BrokerError::InvalidArgument(
                "repair_stream must not be empty".to_owned(),
            ));
        }
        policy.namespace = normalize_namespace(&policy.namespace);
        if policy.dlq_stream.trim().is_empty() {
            policy.dlq_stream = format!("{}.dlq", policy.source_stream);
        }
        self.policies
            .change(|all| {
                all.insert(
                    key(&policy.namespace, &policy.source_stream),
                    policy.clone(),
                );
                Ok(())
            })
            .await?;
        Ok(policy)
    }

    /// Lists all registered reflection policies, sorted by `(namespace, source_stream)`.
    #[must_use]
    pub fn list_policies(&self) -> Vec<ReflectionPolicy> {
        let mut list: Vec<ReflectionPolicy> =
            self.policies.read(|all| all.values().cloned().collect());
        list.sort_by(|a, b| {
            a.namespace
                .cmp(&b.namespace)
                .then_with(|| a.source_stream.cmp(&b.source_stream))
        });
        list
    }

    /// Removes a reflection policy for `(namespace, source_stream)`. Returns whether it existed.
    ///
    /// # Errors
    /// Fails if the change cannot be saved.
    pub async fn delete_policy(&self, namespace: &str, source_stream: &str) -> BrokerResult<bool> {
        let key = key(&normalize_namespace(namespace), source_stream);
        self.policies
            .change(|all| Ok(all.remove(&key).is_some()))
            .await
    }

    /// Returns the registered policy for `(namespace, source_stream)`, if any.
    #[must_use]
    pub fn get_policy(&self, namespace: &str, source_stream: &str) -> Option<ReflectionPolicy> {
        self.policies
            .get(&key(&normalize_namespace(namespace), source_stream))
    }

    /// Handles a schema validation failure for a publish to `(namespace, source_stream)`.
    ///
    /// Returns `Ok(None)` if no [`ReflectionPolicy`] is configured for the stream.
    ///
    /// # Errors
    /// Returns a [`BrokerError`] if publishing the repair or DLQ event fails.
    pub async fn handle_validation_failure(
        &self,
        namespace: &str,
        source_stream: &str,
        env: &CloudEventEnvelope,
        validation_error: &str,
        expected_schema: Option<serde_json::Value>,
    ) -> BrokerResult<Option<ReflectionOutcome>> {
        let Some(policy) = self.get_policy(namespace, source_stream) else {
            return Ok(None);
        };

        let current_attempt = env
            .headers
            .get(REPAIR_ATTEMPT_HEADER)
            .and_then(|v| v.trim().parse::<u32>().ok())
            .unwrap_or(0);

        let rejected_payload = serde_json::from_slice::<serde_json::Value>(&env.payload)
            .unwrap_or_else(|_| {
                serde_json::Value::String(String::from_utf8_lossy(&env.payload).into_owned())
            });

        let (target_stream, event_type, next_attempt, exhausted) =
            if current_attempt < policy.max_repair_attempts {
                (
                    policy.repair_stream.clone(),
                    REPAIR_REQUESTED_EVENT_TYPE,
                    current_attempt.saturating_add(1),
                    false,
                )
            } else {
                (
                    policy.dlq_stream.clone(),
                    REPAIR_EXHAUSTED_EVENT_TYPE,
                    current_attempt,
                    true,
                )
            };

        // Ensure destination stream exists (schemaless) so reflection never fails on missing stream.
        let mut cfg = StreamConfig::new(policy.namespace.clone(), target_stream.clone());
        cfg.schemaless = true;
        let _ = self.broker.create_stream(cfg);

        let repair_body = serde_json::json!({
            "original_namespace": policy.namespace,
            "original_stream": policy.source_stream,
            "original_event_id": env.id,
            "original_event_type": env.event_type,
            "original_source": env.source,
            "attempt": next_attempt,
            "max_repair_attempts": policy.max_repair_attempts,
            "exhausted": exhausted,
            "validation_error": validation_error,
            "expected_schema": expected_schema,
            "rejected_payload": rejected_payload,
            "rejected_at_ns": now_ns(),
        });

        let payload_bytes = serde_json::to_vec(&repair_body)
            .map_err(|e| BrokerError::InvalidArgument(e.to_string()))?;

        let mut headers = HashMap::new();
        headers.insert(REPAIR_ATTEMPT_HEADER.to_owned(), next_attempt.to_string());
        headers.insert(
            "x-chaski-original-stream".to_owned(),
            policy.source_stream.clone(),
        );
        if !env.id.is_empty() {
            headers.insert("x-chaski-original-event-id".to_owned(), env.id.clone());
        }

        let repair_env = CloudEventEnvelope {
            source: "chaski://reflection-guard".to_owned(),
            event_type: event_type.to_owned(),
            datacontenttype: "application/json".to_owned(),
            partition_key: env.partition_key.clone(),
            task_id: env.task_id.clone(),
            correlation_id: env.correlation_id.clone(),
            causation_id: env.id.clone(),
            traceparent: env.traceparent.clone(),
            headers,
            payload: Bytes::from(payload_bytes),
            ..Default::default()
        };

        let out = self
            .broker
            .publish(&policy.namespace, &target_stream, repair_env)
            .await?;

        Ok(Some(ReflectionOutcome {
            routed_to: target_stream,
            attempt: next_attempt,
            max_repair_attempts: policy.max_repair_attempts,
            exhausted,
            repair_event_id: out.message_id,
            sequence: out.sequence,
        }))
    }
}
