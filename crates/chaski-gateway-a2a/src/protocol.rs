//! A2A `v1.0` canonical wire types, Agent Card, Task state mapping, and JSON-RPC 2.0 envelopes.

use chaski_core::normalize_namespace;
use std::collections::BTreeMap;

use chaski_agents::{TaskArtifact, TaskRecord, TaskState};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// Pinned A2A protocol specification version.
pub const A2A_PROTOCOL_VERSION: &str = "1.0";

/// System stream receiving A2A task/federation audit events.
pub const A2A_AUDIT_STREAM: &str = "_sys.audit.a2a";

/// A2A `v1.0` protocol binding advertised in `supportedInterfaces`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentInterface {
    /// Endpoint URL for this binding.
    pub url: String,
    /// Protocol binding (`"JSONRPC"` or `"HTTP+JSON"`).
    pub protocol_binding: String,
    /// Protocol version (`"1.0"`).
    #[serde(default = "default_version")]
    pub protocol_version: String,
}

fn default_version() -> String {
    A2A_PROTOCOL_VERSION.to_owned()
}

/// A2A `v1.0` server capability flags.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct A2aCapabilities {
    /// Whether SSE streaming (`message/stream`, `tasks/subscribe`) is supported.
    pub streaming: bool,
    /// Whether push notification webhooks are supported.
    pub push_notifications: bool,
    /// Whether state transition history is preserved.
    pub state_transition_history: bool,
}

/// Skill advertised in an A2A `v1.0` Agent Card.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct A2aSkill {
    /// Skill identifier (maps 1-to-1 to Chaski capability name).
    pub id: String,
    /// Display name.
    pub name: String,
    /// Human-readable description.
    #[serde(default)]
    pub description: String,
    /// Searchable tags.
    #[serde(default)]
    pub tags: Vec<String>,
}

/// Detached signature entry on an A2A `v1.0` Agent Card (JWS-compatible envelope).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentCardSignature {
    /// Protected header (base64url-like JSON header descriptor).
    pub protected: String,
    /// Hex-encoded HMAC-SHA256 signature over the canonical Agent Card payload.
    pub signature: String,
}

/// A2A `v1.0` Agent Card served at `/.well-known/agent-card.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct A2aAgentCard {
    /// A2A protocol version (`"1.0"`).
    #[serde(default = "default_version")]
    pub protocol_version: String,
    /// Agent/broker display name.
    pub name: String,
    /// Description.
    #[serde(default)]
    pub description: String,
    /// Semantic version.
    #[serde(default)]
    pub version: String,
    /// Supported protocol bindings (JSON-RPC 2.0, HTTP+JSON).
    #[serde(default)]
    pub supported_interfaces: Vec<AgentInterface>,
    /// Supported A2A capabilities.
    pub capabilities: A2aCapabilities,
    /// Skills dynamically aggregated from Chaski's `AgentRegistry`.
    #[serde(default)]
    pub skills: Vec<A2aSkill>,
    /// Optional cryptographic signatures over the card.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub signatures: Vec<AgentCardSignature>,
}

impl A2aAgentCard {
    /// Signs this card using HMAC-SHA256 (`HS256`) with `secret` and attaches an [`AgentCardSignature`].
    pub fn sign_hs256(&mut self, key_id: &str, secret: &[u8]) {
        self.signatures.clear();
        let canonical = serde_json::to_vec(self).unwrap_or_default();
        let protected = format!(r#"{{"alg":"HS256","kid":"{key_id}"}}"#);
        let sig = hmac_sha256_hex(secret, protected.as_bytes(), &canonical);
        self.signatures.push(AgentCardSignature {
            protected,
            signature: sig,
        });
    }

    /// Verifies the attached `HS256` signature against `secret`.
    #[must_use]
    pub fn verify_hs256(&self, secret: &[u8]) -> bool {
        let Some(first) = self.signatures.first() else {
            return false;
        };
        let mut unsigned = self.clone();
        unsigned.signatures.clear();
        let canonical = serde_json::to_vec(&unsigned).unwrap_or_default();
        let expected = hmac_sha256_hex(secret, first.protected.as_bytes(), &canonical);
        first.signature == expected
    }
}

fn hmac_sha256_hex(key: &[u8], header: &[u8], payload: &[u8]) -> String {
    // Standard HMAC-SHA256 (RFC 2104) implemented in pure Rust over sha2::Sha256.
    const BLOCK: usize = 64;
    let mut k_block = [0u8; BLOCK];
    if key.len() > BLOCK {
        let hashed = Sha256::digest(key);
        k_block[..32].copy_from_slice(&hashed);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }
    let mut i_pad = [0x36u8; BLOCK];
    let mut o_pad = [0x5cu8; BLOCK];
    for i in 0..BLOCK {
        i_pad[i] ^= k_block[i];
        o_pad[i] ^= k_block[i];
    }
    let mut inner = Sha256::new();
    inner.update(i_pad);
    inner.update(header);
    inner.update(b".");
    inner.update(payload);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(o_pad);
    outer.update(inner_hash);
    let mac = outer.finalize();

    let mut hex = String::with_capacity(64);
    for b in mac {
        use std::fmt::Write as _;
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

/// Canonical A2A `v1.0` task state strings mapped 1-to-1 with [`TaskState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum A2aTaskState {
    /// Accepted and queued.
    #[serde(rename = "TASK_STATE_SUBMITTED")]
    Submitted,
    /// Actively executing.
    #[serde(rename = "TASK_STATE_WORKING")]
    Working,
    /// Paused awaiting human input / HITL approval.
    #[serde(rename = "TASK_STATE_INPUT_REQUIRED")]
    InputRequired,
    /// Paused awaiting authorization.
    #[serde(rename = "TASK_STATE_AUTH_REQUIRED")]
    AuthRequired,
    /// Completed successfully (terminal).
    #[serde(rename = "TASK_STATE_COMPLETED")]
    Completed,
    /// Failed with error (terminal).
    #[serde(rename = "TASK_STATE_FAILED")]
    Failed,
    /// Canceled (terminal).
    #[serde(rename = "TASK_STATE_CANCELED")]
    Canceled,
    /// Rejected by policy/agent (terminal).
    #[serde(rename = "TASK_STATE_REJECTED")]
    Rejected,
}

impl From<TaskState> for A2aTaskState {
    fn from(value: TaskState) -> Self {
        match value {
            TaskState::Submitted => Self::Submitted,
            TaskState::Working => Self::Working,
            TaskState::InputRequired => Self::InputRequired,
            TaskState::AuthRequired => Self::AuthRequired,
            TaskState::Completed => Self::Completed,
            TaskState::Failed => Self::Failed,
            TaskState::Canceled => Self::Canceled,
            TaskState::Rejected => Self::Rejected,
        }
    }
}

/// Single content part inside an A2A message or artifact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct A2aPart {
    /// Optional UTF-8 text content.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Optional structured JSON data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    /// Optional MIME type. Versions before 1.0 call it `mimeType`.
    #[serde(
        default,
        rename = "mediaType",
        alias = "mimeType",
        skip_serializing_if = "Option::is_none"
    )]
    pub mime_type: Option<String>,
}

impl A2aPart {
    /// Creates a plain-text part.
    #[must_use]
    pub fn text(s: impl Into<String>) -> Self {
        Self {
            text: Some(s.into()),
            data: None,
            mime_type: Some("text/plain".to_owned()),
        }
    }

    /// Creates a structured JSON data part.
    #[must_use]
    pub fn data(val: Value) -> Self {
        Self {
            text: None,
            data: Some(val),
            mime_type: Some("application/json".to_owned()),
        }
    }
}

/// A2A `v1.0` message exchanged in `SendMessage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct A2aMessage {
    /// `"ROLE_USER"` or `"ROLE_AGENT"` (`"user"` or `"agent"` before version 1.0).
    #[serde(default = "default_role")]
    pub role: String,
    /// Message parts.
    #[serde(default)]
    pub parts: Vec<A2aPart>,
    /// Optional message ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// Optional existing task ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Optional conversation/context ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_id: Option<String>,
    /// Optional arbitrary metadata (e.g. `skill`, `namespace`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, Value>,
}

fn default_role() -> String {
    "user".to_owned()
}

/// Status block on an [`A2aTask`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct A2aTaskStatus {
    /// Canonical A2A `v1.0` state.
    pub state: A2aTaskState,
    /// Optional status message or error description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<A2aMessage>,
    /// Update time in nanoseconds since the Unix epoch, an RFC 3339 `timestamp` on the wire.
    /// Zero when the other server leaves it out.
    #[serde(
        default,
        rename = "timestamp",
        alias = "timestampNs",
        with = "wire_time",
        skip_serializing_if = "is_unknown"
    )]
    pub timestamp_ns: i64,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde passes a reference"
)]
const fn is_unknown(timestamp_ns: &i64) -> bool {
    *timestamp_ns == 0
}

/// A2A sends times as RFC 3339 text. Chaski up to 0.10 sent nanoseconds in `timestampNs`.
mod wire_time {
    use jiff::Timestamp;
    use serde::{Deserialize, Deserializer, Serializer, de::Error, ser::Error as _};

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Wire {
        Text(String),
        Nanoseconds(i64),
        Missing(()),
    }

    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "serde passes a reference"
    )]
    pub(super) fn serialize<S: Serializer>(ns: &i64, serializer: S) -> Result<S::Ok, S::Error> {
        let time = Timestamp::from_nanosecond(i128::from(*ns)).map_err(S::Error::custom)?;
        serializer.collect_str(&time)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i64, D::Error> {
        match Wire::deserialize(deserializer)? {
            Wire::Text(text) => {
                let time: Timestamp = text.parse().map_err(D::Error::custom)?;
                i64::try_from(time.as_nanosecond()).map_err(D::Error::custom)
            }
            Wire::Nanoseconds(ns) => Ok(ns),
            Wire::Missing(()) => Ok(0),
        }
    }
}

/// Artifact attached to an [`A2aTask`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct A2aArtifact {
    /// Artifact ID.
    pub artifact_id: String,
    /// Artifact name.
    #[serde(default)]
    pub name: String,
    /// Artifact parts.
    pub parts: Vec<A2aPart>,
}

impl From<&TaskArtifact> for A2aArtifact {
    fn from(a: &TaskArtifact) -> Self {
        Self {
            artifact_id: a.id.clone(),
            name: a.name.clone(),
            parts: vec![A2aPart {
                text: None,
                data: Some(a.data.clone()),
                mime_type: Some(a.mime_type.clone()),
            }],
        }
    }
}

/// A2A `v1.0` Task representation mapped 1-to-1 from [`TaskRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct A2aTask {
    /// Task ID.
    pub id: String,
    /// Context / namespace identifier.
    #[serde(default)]
    pub context_id: String,
    /// Current status.
    pub status: A2aTaskStatus,
    /// Emitted artifacts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifacts: Vec<A2aArtifact>,
    /// Metadata (capability, assigned agent, result).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, Value>,
}

impl From<&TaskRecord> for A2aTask {
    fn from(t: &TaskRecord) -> Self {
        let mut metadata = BTreeMap::new();
        metadata.insert("capability".to_owned(), Value::String(t.capability.clone()));
        if let Some(agent) = &t.assigned_agent_id {
            metadata.insert("assignedAgentId".to_owned(), Value::String(agent.clone()));
        }
        if let Some(res) = &t.result {
            metadata.insert("result".to_owned(), res.clone());
        }
        let status_msg = t.error.as_ref().map(|err| A2aMessage {
            role: "ROLE_AGENT".to_owned(),
            parts: vec![A2aPart::text(err.clone())],
            message_id: Some(format!("{}:status", t.task_id)),
            task_id: Some(t.task_id.clone()),
            context_id: Some(t.namespace.clone()),
            metadata: BTreeMap::new(),
        });
        Self {
            id: t.task_id.clone(),
            context_id: t.namespace.clone(),
            status: A2aTaskStatus {
                state: A2aTaskState::from(t.state),
                message: status_msg,
                timestamp_ns: t.updated_at_ns,
            },
            artifacts: t.artifacts.iter().map(A2aArtifact::from).collect(),
            metadata,
        }
    }
}

/// Request body for `SendMessage` (`message/send`) and `SendStreamingMessage` (`message/stream`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendMessageParams {
    /// Incoming A2A message.
    pub message: A2aMessage,
    /// Optional target skill / capability override.
    #[serde(default)]
    pub skill: Option<String>,
    /// Optional namespace override.
    #[serde(default)]
    pub namespace: Option<String>,
    /// Optional push notification config to attach immediately.
    #[serde(default)]
    pub push_notification_config: Option<PushNotificationConfig>,
}

impl SendMessageParams {
    /// Namespace the task will be created in.
    #[must_use]
    pub fn target_namespace(&self) -> String {
        normalize_namespace(
            self.namespace
                .as_deref()
                .or(self.message.context_id.as_deref())
                .unwrap_or("default"),
        )
    }
}

/// Push notification webhook configuration for an A2A task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PushNotificationConfig {
    /// Destination webhook URL (validated by SSRF CIDR guard).
    pub url: String,
    /// Optional bearer token sent in `X-A2A-Notification-Token`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// Opt-in flag to allow private/loopback webhook URLs (default `false`).
    #[serde(default)]
    pub allow_private_urls: bool,
}

/// Live SSE event emitted by `SendStreamingMessage` and `SubscribeToTask`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct A2aStreamEvent {
    /// Target task ID.
    pub task_id: String,
    /// Event kind (`"statusUpdate"` or `"artifactUpdate"`).
    pub kind: String,
    /// Current task snapshot.
    pub task: A2aTask,
    /// True if the task reached a terminal state.
    pub r#final: bool,
}

impl A2aStreamEvent {
    /// Whether nothing follows until somebody acts: the task is over, or it waits for input.
    #[must_use]
    pub const fn ends_stream(&self) -> bool {
        self.r#final
            || matches!(
                self.task.status.state,
                A2aTaskState::InputRequired | A2aTaskState::AuthRequired
            )
    }

    /// The event as an A2A `v1.0` `StreamResponse`.
    #[must_use]
    pub fn stream_response(&self) -> Value {
        serde_json::json!({
            "statusUpdate": {
                "taskId": self.task_id,
                "contextId": self.task.context_id,
                "status": self.task.status,
                "metadata": self.task.metadata,
            }
        })
    }
}

/// JSON-RPC 2.0 request envelope for `POST /a2a`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct A2aRpcRequest {
    /// Always `"2.0"`.
    #[serde(default = "default_jsonrpc")]
    pub jsonrpc: String,
    /// Request identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<Value>,
    /// Method name (e.g. `"message/send"`, `"tasks/get"`, `"tasks/cancel"`).
    pub method: String,
    /// Optional parameters.
    #[serde(default)]
    pub params: Option<Value>,
}

fn default_jsonrpc() -> String {
    "2.0".to_owned()
}

/// JSON-RPC 2.0 response envelope for `POST /a2a`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct A2aRpcResponse {
    /// Always `"2.0"`.
    pub jsonrpc: String,
    /// Echoed request ID.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<Value>,
    /// Result payload on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// Error payload on failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<A2aRpcError>,
}

impl A2aRpcResponse {
    /// Builds a successful JSON-RPC 2.0 response.
    #[must_use]
    pub fn ok(id: Option<Value>, result: Value) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            id,
            result: Some(result),
            error: None,
        }
    }

    /// Builds an error JSON-RPC 2.0 response.
    #[must_use]
    pub fn err(id: Option<Value>, code: i32, message: impl Into<String>) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            id,
            result: None,
            error: Some(A2aRpcError {
                code,
                message: message.into(),
            }),
        }
    }
}

/// JSON-RPC 2.0 error object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct A2aRpcError {
    /// Error code.
    pub code: i32,
    /// Error message.
    pub message: String,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn status(time: &Value) -> A2aTaskStatus {
        let mut wire = serde_json::json!({ "state": "TASK_STATE_WORKING" });
        if let Some((key, value)) = time.as_object().and_then(|o| o.iter().next()) {
            wire[key] = value.clone();
        }
        serde_json::from_value(wire).unwrap()
    }

    #[test]
    fn a_status_carries_its_time_as_the_standard_says() {
        let ns = 1_798_091_513_981_129_666;
        let sent = serde_json::json!({ "timestamp": "2026-12-24T05:51:53.981129666Z" });
        assert_eq!(status(&sent).timestamp_ns, ns);
        let wire = serde_json::to_value(status(&sent)).unwrap();
        assert_eq!(wire["timestamp"], sent["timestamp"]);
        assert!(wire.get("timestampNs").is_none());

        // An offset, a version of Chaski before this one, and servers that send no time.
        let offset = serde_json::json!({ "timestamp": "2026-12-24T02:51:53.981129666-03:00" });
        assert_eq!(status(&offset).timestamp_ns, ns);
        assert_eq!(
            status(&serde_json::json!({ "timestampNs": ns })).timestamp_ns,
            ns
        );
        for none in [
            serde_json::json!({}),
            serde_json::json!({ "timestamp": null }),
        ] {
            let status = status(&none);
            assert_eq!(status.timestamp_ns, 0);
            assert!(
                serde_json::to_value(status)
                    .unwrap()
                    .get("timestamp")
                    .is_none()
            );
        }
    }
}
