//! Event-driven governance: `_sys.metadata.changes` and Live Policy-as-Events (`_sys.policies`).

use std::sync::Arc;

use chaski_core::{Broker, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::warn;
use uuid::Uuid;

use crate::rbac::AclRule;

/// System stream receiving all metadata catalog mutations (streams, schemas, agents, policies).
pub const METADATA_CHANGES_STREAM: &str = "_sys.metadata.changes";

/// System stream storing live Policy-as-Events ACL updates (`_sys.policies`).
pub const POLICIES_STREAM: &str = "_sys.policies";

/// Action applied by a [`PolicyEvent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyChangeKind {
    /// Insert or replace an ACL rule live.
    Upsert,
    /// Remove an ACL rule live.
    Delete,
}

/// Live Policy-as-Events record published to `_sys.policies`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolicyEvent {
    /// Target policy/rule ID.
    pub policy_id: String,
    /// `upsert` or `delete`.
    pub kind: PolicyChangeKind,
    /// Rule payload (present for `upsert`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule: Option<AclRule>,
    /// Verified actor who made the change.
    pub actor: String,
    /// Human-readable reason / change ticket.
    #[serde(default)]
    pub reason: String,
    /// Timestamp in nanoseconds.
    pub timestamp_ns: i64,
}

/// Structured metadata catalog change event published to `_sys.metadata.changes`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetadataChangeEvent {
    /// Entity type (`"stream"`, `"schema"`, `"agent"`, `"policy"`, `"api_key"`).
    pub entity_kind: String,
    /// Entity identifier.
    pub entity_id: String,
    /// Mutation verb (`"created"`, `"updated"`, `"deleted"`, `"revoked"`).
    pub operation: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Verified actor.
    pub actor: String,
    /// Optional structured details.
    #[serde(default)]
    pub details: Value,
    /// Timestamp in nanoseconds.
    pub timestamp_ns: i64,
}

/// Publishes a [`MetadataChangeEvent`] to `_sys.metadata.changes`.
pub async fn publish_metadata_change(broker: &Arc<Broker>, event: &MetadataChangeEvent) {
    let mut cfg = StreamConfig::new("default", METADATA_CHANGES_STREAM);
    cfg.schemaless = true;
    let _ = broker.create_stream(cfg);

    let Ok(payload) = serde_json::to_vec(event) else {
        return;
    };
    let env = CloudEventEnvelope {
        id: Uuid::now_v7().to_string(),
        source: "chaski://governance/metadata".to_owned(),
        specversion: "1.0".to_owned(),
        event_type: format!("chaski.metadata.{}.{}", event.entity_kind, event.operation),
        datacontenttype: "application/json".to_owned(),
        payload: payload.into(),
        partition_key: event.entity_id.clone(),
        sender: event.actor.clone(),
        ..CloudEventEnvelope::default()
    };
    if let Err(err) = broker
        .publish("default", METADATA_CHANGES_STREAM, env)
        .await
    {
        warn!(error = %err, "failed to publish _sys.metadata.changes event");
    }
}

/// Publishes a [`PolicyEvent`] to `_sys.policies`.
pub async fn publish_policy_event(broker: &Arc<Broker>, event: &PolicyEvent) {
    let mut cfg = StreamConfig::new("default", POLICIES_STREAM);
    cfg.schemaless = true;
    let _ = broker.create_stream(cfg);

    let Ok(payload) = serde_json::to_vec(event) else {
        return;
    };
    let env = CloudEventEnvelope {
        id: Uuid::now_v7().to_string(),
        source: "chaski://governance/policies".to_owned(),
        specversion: "1.0".to_owned(),
        event_type: match event.kind {
            PolicyChangeKind::Upsert => "chaski.policy.upserted".to_owned(),
            PolicyChangeKind::Delete => "chaski.policy.deleted".to_owned(),
        },
        datacontenttype: "application/json".to_owned(),
        payload: payload.into(),
        partition_key: event.policy_id.clone(),
        sender: event.actor.clone(),
        ..CloudEventEnvelope::default()
    };
    if let Err(err) = broker.publish("default", POLICIES_STREAM, env).await {
        warn!(error = %err, "failed to publish _sys.policies event");
    }
}

/// Helper to build a [`MetadataChangeEvent`] stamped with current time.
#[must_use]
pub fn metadata_change(
    entity_kind: &str,
    entity_id: &str,
    operation: &str,
    namespace: &str,
    actor: &str,
    details: Value,
) -> MetadataChangeEvent {
    MetadataChangeEvent {
        entity_kind: entity_kind.to_owned(),
        entity_id: entity_id.to_owned(),
        operation: operation.to_owned(),
        namespace: namespace.to_owned(),
        actor: actor.to_owned(),
        details,
        timestamp_ns: now_ns(),
    }
}
