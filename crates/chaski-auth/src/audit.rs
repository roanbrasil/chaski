//! Tamper-evident hash-chained security audit log (`_sys.audit.security`).

use std::sync::Arc;

use chaski_core::{Broker, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use tracing::warn;
use uuid::Uuid;

use crate::error::{AuthError, AuthResult};

/// System stream storing tamper-evident hash-chained security audit entries.
pub const SECURITY_AUDIT_STREAM: &str = "_sys.audit.security";

/// Genesis `prev_hash` for sequence `1`.
pub const GENESIS_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// Single tamper-evident audit log entry linked cryptographically to the previous entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEntry {
    /// Monotonic chain sequence number (1-based).
    pub seq: u64,
    /// Commit timestamp in nanoseconds.
    pub timestamp_ns: i64,
    /// Verified actor subject.
    pub actor: String,
    /// Action performed (e.g. `"publish"`, `"policy.upsert"`, `"key.create"`).
    pub action: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Target stream or resource.
    pub resource: String,
    /// Event type (if applicable).
    pub event_type: String,
    /// Outcome (`"allow"`, `"deny"`, `"applied"`).
    pub outcome: String,
    /// Optional detail or denial reason.
    pub reason: String,
    /// SHA-256 hex digest of the preceding entry (`GENESIS_HASH` for `seq == 1`).
    pub prev_hash: String,
    /// SHA-256 hex digest of `prev_hash || canonical_fields`.
    pub entry_hash: String,
}

impl AuditEntry {
    /// Computes the deterministic SHA-256 hex digest over this entry's fields and `prev_hash`.
    #[must_use]
    pub fn compute_hash(&self) -> String {
        let mut h = Sha256::new();
        h.update(self.seq.to_le_bytes());
        h.update(self.timestamp_ns.to_le_bytes());
        h.update(self.actor.as_bytes());
        h.update(b"|");
        h.update(self.action.as_bytes());
        h.update(b"|");
        h.update(self.namespace.as_bytes());
        h.update(b"|");
        h.update(self.resource.as_bytes());
        h.update(b"|");
        h.update(self.event_type.as_bytes());
        h.update(b"|");
        h.update(self.outcome.as_bytes());
        h.update(b"|");
        h.update(self.reason.as_bytes());
        h.update(b"|");
        h.update(self.prev_hash.as_bytes());
        let digest = h.finalize();
        let mut out = String::with_capacity(64);
        for b in digest {
            use std::fmt::Write as _;
            let _ = write!(out, "{b:02x}");
        }
        out
    }
}

/// Result of verifying a hash-chained audit log (`chaski audit verify`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditVerifyReport {
    /// `true` if every link and entry hash is cryptographically intact.
    pub valid: bool,
    /// Total entries checked.
    pub entries_checked: usize,
    /// Tip `entry_hash` of the last valid entry (or `GENESIS_HASH` if empty).
    pub head_hash: String,
    /// First broken sequence number if tampered.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tampered_at_seq: Option<u64>,
    /// Failure description if tampered.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Verifies an ordered slice of [`AuditEntry`] records for hash-chain integrity.
#[must_use]
pub fn verify_audit_chain(entries: &[AuditEntry]) -> AuditVerifyReport {
    let mut expected_prev = GENESIS_HASH.to_owned();

    for (expected_seq, entry) in (1u64..).zip(entries.iter()) {
        if entry.seq != expected_seq {
            return AuditVerifyReport {
                valid: false,
                entries_checked: usize::try_from(expected_seq.saturating_sub(1)).unwrap_or(0),
                head_hash: expected_prev,
                tampered_at_seq: Some(entry.seq),
                error: Some(format!(
                    "sequence gap or reorder: expected {expected_seq}, found {}",
                    entry.seq
                )),
            };
        }
        if entry.prev_hash != expected_prev {
            let reason = format!(
                "broken prev_hash link at seq {}: expected {expected_prev}, found {}",
                entry.seq, entry.prev_hash
            );
            return AuditVerifyReport {
                valid: false,
                entries_checked: usize::try_from(expected_seq.saturating_sub(1)).unwrap_or(0),
                head_hash: expected_prev,
                tampered_at_seq: Some(entry.seq),
                error: Some(reason),
            };
        }
        let recomputed = entry.compute_hash();
        if entry.entry_hash != recomputed {
            return AuditVerifyReport {
                valid: false,
                entries_checked: usize::try_from(expected_seq.saturating_sub(1)).unwrap_or(0),
                head_hash: expected_prev,
                tampered_at_seq: Some(entry.seq),
                error: Some(format!(
                    "hash mismatch at seq {}: expected {recomputed}, found {}",
                    entry.seq, entry.entry_hash
                )),
            };
        }
        expected_prev.clone_from(&entry.entry_hash);
    }

    AuditVerifyReport {
        valid: true,
        entries_checked: entries.len(),
        head_hash: expected_prev,
        tampered_at_seq: None,
        error: None,
    }
}

#[derive(Debug)]
struct ChainState {
    initialized: bool,
    next_seq: u64,
    last_hash: String,
}

/// Appends hash-chained [`AuditEntry`] records to `_sys.audit.security` on [`Broker`].
#[derive(Debug)]
pub struct AuditChain {
    broker: Arc<Broker>,
    state: Mutex<ChainState>,
}

impl AuditChain {
    /// Creates an [`AuditChain`] backed by `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            state: Mutex::new(ChainState {
                initialized: false,
                next_seq: 1,
                last_hash: GENESIS_HASH.to_owned(),
            }),
        }
    }

    async fn read_all_entries_inner(&self) -> AuthResult<Vec<AuditEntry>> {
        const PAGE: usize = 500;
        let mut from_seq = 1u64;
        let mut out = Vec::new();
        loop {
            let Ok(deliveries) = self
                .broker
                .read_events("default", SECURITY_AUDIT_STREAM, from_seq, PAGE)
                .await
            else {
                break;
            };
            if deliveries.is_empty() {
                break;
            }
            let count = deliveries.len();
            let mut max_stream_seq = from_seq;
            for d in deliveries {
                if d.sequence >= max_stream_seq {
                    max_stream_seq = d.sequence;
                }
                if let Some(env) = d.event {
                    let entry: AuditEntry = serde_json::from_slice(&env.payload)?;
                    out.push(entry);
                }
            }
            if count < PAGE {
                break;
            }
            from_seq = max_stream_seq.saturating_add(1);
        }
        out.sort_by_key(|e| e.seq);
        Ok(out)
    }

    /// Appends a new hash-chained entry to `_sys.audit.security`.
    #[allow(clippy::too_many_arguments)]
    pub async fn append(
        &self,
        actor: &str,
        action: &str,
        namespace: &str,
        resource: &str,
        event_type: &str,
        outcome: &str,
        reason: &str,
    ) -> AuditEntry {
        let mut st = self.state.lock().await;
        if !st.initialized {
            if let Ok(existing) = self.read_all_entries_inner().await
                && let Some(last) = existing.last()
            {
                st.next_seq = last.seq.saturating_add(1);
                st.last_hash.clone_from(&last.entry_hash);
            }
            st.initialized = true;
        }
        let mut entry = AuditEntry {
            seq: st.next_seq,
            timestamp_ns: now_ns(),
            actor: actor.to_owned(),
            action: action.to_owned(),
            namespace: namespace.to_owned(),
            resource: resource.to_owned(),
            event_type: event_type.to_owned(),
            outcome: outcome.to_owned(),
            reason: reason.to_owned(),
            prev_hash: st.last_hash.clone(),
            entry_hash: String::new(),
        };
        entry.entry_hash = entry.compute_hash();
        st.next_seq += 1;
        st.last_hash.clone_from(&entry.entry_hash);
        drop(st);

        let mut cfg = StreamConfig::new("default", SECURITY_AUDIT_STREAM);
        cfg.schemaless = true;
        let _ = self.broker.create_stream(cfg);

        if let Ok(payload) = serde_json::to_vec(&entry) {
            let env = CloudEventEnvelope {
                id: Uuid::now_v7().to_string(),
                source: "chaski://auth/audit".to_owned(),
                specversion: "1.0".to_owned(),
                event_type: "chaski.audit.security".to_owned(),
                datacontenttype: "application/json".to_owned(),
                payload: payload.into(),
                partition_key: "audit-chain".to_owned(),
                sender: actor.to_owned(),
                ..CloudEventEnvelope::default()
            };
            if let Err(err) = self
                .broker
                .publish("default", SECURITY_AUDIT_STREAM, env)
                .await
            {
                warn!(error = %err, "failed to publish _sys.audit.security entry");
            }
        }

        entry
    }

    /// Reads up to `limit` audit entries from `_sys.audit.security`.
    ///
    /// # Errors
    /// Returns [`AuthError::Broker`] or [`AuthError::Json`].
    pub async fn read_entries(&self, limit: usize) -> AuthResult<Vec<AuditEntry>> {
        let mut all = self.read_all_entries_inner().await?;
        if all.len() > limit {
            all.truncate(limit);
        }
        Ok(all)
    }

    /// Reads and cryptographically verifies the entire `_sys.audit.security` chain.
    ///
    /// # Errors
    /// Returns [`AuthError::AuditTampered`] if verification fails, or storage errors.
    pub async fn verify_stored_chain(&self) -> AuthResult<AuditVerifyReport> {
        let entries = self.read_all_entries_inner().await?;
        let report = verify_audit_chain(&entries);
        if !report.valid {
            return Err(AuthError::AuditTampered {
                sequence: report.tampered_at_seq.unwrap_or(0),
                reason: report.error.unwrap_or_else(|| "unknown tamper".to_owned()),
            });
        }
        Ok(report)
    }
}
