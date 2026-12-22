//! Tamper-evident hash-chained security audit log (`_sys.audit.security`).

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use std::time::Instant;

use chaski_core::{Broker, BrokerError, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use tracing::error;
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

/// Running verification state, so a chain of any length is checked page by page.
#[derive(Debug)]
struct ChainCursor {
    checked: u64,
    head: String,
}

impl ChainCursor {
    fn genesis() -> Self {
        Self {
            checked: 0,
            head: GENESIS_HASH.to_owned(),
        }
    }

    fn accept(&mut self, entry: &AuditEntry) -> Result<(), String> {
        let expected_seq = self.checked + 1;
        if entry.seq != expected_seq {
            return Err(format!(
                "sequence gap or reorder: expected {expected_seq}, found {}",
                entry.seq
            ));
        }
        if entry.prev_hash != self.head {
            return Err(format!(
                "broken prev_hash link at seq {}: expected {}, found {}",
                entry.seq, self.head, entry.prev_hash
            ));
        }
        let recomputed = entry.compute_hash();
        if entry.entry_hash != recomputed {
            return Err(format!(
                "hash mismatch at seq {}: expected {recomputed}, found {}",
                entry.seq, entry.entry_hash
            ));
        }
        self.checked = expected_seq;
        self.head.clone_from(&entry.entry_hash);
        Ok(())
    }

    fn report(self, failure: Option<(u64, String)>) -> AuditVerifyReport {
        let (tampered_at_seq, error) = failure.unzip();
        AuditVerifyReport {
            valid: error.is_none(),
            entries_checked: usize::try_from(self.checked).unwrap_or(usize::MAX),
            head_hash: self.head,
            tampered_at_seq,
            error,
        }
    }
}

/// Verifies an ordered slice of [`AuditEntry`] records for hash-chain integrity.
#[must_use]
pub fn verify_audit_chain(entries: &[AuditEntry]) -> AuditVerifyReport {
    let mut cursor = ChainCursor::genesis();
    for entry in entries {
        if let Err(reason) = cursor.accept(entry) {
            return cursor.report(Some((entry.seq, reason)));
        }
    }
    cursor.report(None)
}

#[derive(Debug)]
struct ChainState {
    next_seq: u64,
    last_hash: String,
}

/// Appends hash-chained [`AuditEntry`] records to `_sys.audit.security` on [`Broker`].
#[derive(Debug)]
pub struct AuditChain {
    broker: Arc<Broker>,
    /// `None` until the tip has been read back from the stream.
    state: Mutex<Option<ChainState>>,
}

const PAGE: usize = 500;

static LOCKS: AtomicU64 = AtomicU64::new(0);
static WAIT_US: AtomicU64 = AtomicU64::new(0);
static APPEND_US: AtomicU64 = AtomicU64::new(0);
static ERRORS: AtomicU64 = AtomicU64::new(0);

/// Process-wide security audit counters, independent of tenant and transport.
#[derive(Clone, Copy, Debug)]
pub struct AuditTiming {
    /// Number of times an append acquired the chain lock.
    pub locks: u64,
    /// Elapsed microseconds waiting to acquire the lock.
    pub wait_us: u64,
    /// Elapsed microseconds in completed attempts, including lock wait.
    pub append_us: u64,
    /// Failed attempts to link or persist an audit record.
    pub failures: u64,
}

/// Read independent cumulative counters. In-flight attempts may span two scrapes.
#[must_use]
pub fn audit_timing() -> AuditTiming {
    AuditTiming {
        locks: LOCKS.load(Relaxed),
        wait_us: WAIT_US.load(Relaxed),
        append_us: APPEND_US.load(Relaxed),
        failures: ERRORS.load(Relaxed),
    }
}

fn micros(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_micros()).unwrap_or(u64::MAX)
}

impl AuditChain {
    /// Creates an [`AuditChain`] backed by `broker`. The first append continues from the last
    /// entry already stored, so the chain survives restarts.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            state: Mutex::new(None),
        }
    }

    async fn end_sequence(&self) -> AuthResult<u64> {
        match self
            .broker
            .end_offsets("default", SECURITY_AUDIT_STREAM)
            .await
        {
            Ok(ends) => Ok(ends.values().copied().max().unwrap_or_default()),
            Err(BrokerError::StreamNotFound { .. }) => Ok(0),
            Err(err) => Err(err.into()),
        }
    }

    async fn read_page(&self, from: u64, limit: usize) -> AuthResult<Vec<(u64, AuditEntry)>> {
        self.broker
            .read_events("default", SECURITY_AUDIT_STREAM, from, limit)
            .await?
            .into_iter()
            .filter_map(|d| d.event.map(|env| (d.sequence, env)))
            .map(|(seq, env)| Ok((seq, serde_json::from_slice(&env.payload)?)))
            .collect()
    }

    async fn recover_tip(&self) -> AuthResult<ChainState> {
        let end = self.end_sequence().await?;
        if end > 0 {
            let last = self.read_page(end, 1).await?.pop().ok_or_else(|| {
                AuthError::Storage(format!("audit entry at offset {end} is unreadable"))
            })?;
            return Ok(ChainState {
                next_seq: last.1.seq + 1,
                last_hash: last.1.entry_hash,
            });
        }
        let mut cfg = StreamConfig::new("default", SECURITY_AUDIT_STREAM);
        cfg.schemaless = true;
        match self.broker.create_stream(cfg) {
            Ok(_) | Err(BrokerError::StreamAlreadyExists { .. }) => {}
            Err(err) => return Err(err.into()),
        }
        Ok(ChainState {
            next_seq: 1,
            last_hash: GENESIS_HASH.to_owned(),
        })
    }

    /// Appends a new hash-chained entry to `_sys.audit.security`.
    ///
    /// The chain only advances once the entry is stored. Entries are written in chain order.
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
        let mut entry = AuditEntry {
            seq: 0,
            timestamp_ns: now_ns(),
            actor: actor.to_owned(),
            action: action.to_owned(),
            namespace: namespace.to_owned(),
            resource: resource.to_owned(),
            event_type: event_type.to_owned(),
            outcome: outcome.to_owned(),
            reason: reason.to_owned(),
            prev_hash: String::new(),
            entry_hash: String::new(),
        };
        let started = Instant::now();
        let result = self.link_and_store(&mut entry).await;
        APPEND_US.fetch_add(micros(started), Relaxed);
        if let Err(err) = result {
            ERRORS.fetch_add(1, Relaxed);
            error!(error = %err, actor, action, outcome, "security audit entry was not stored");
        }
        entry
    }

    async fn link_and_store(&self, entry: &mut AuditEntry) -> AuthResult<()> {
        let queued = Instant::now();
        let mut guard = self.state.lock().await;
        WAIT_US.fetch_add(micros(queued), Relaxed);
        LOCKS.fetch_add(1, Relaxed);
        let mut tip = match guard.take() {
            Some(tip) => tip,
            None => self.recover_tip().await?,
        };
        entry.seq = tip.next_seq;
        entry.prev_hash.clone_from(&tip.last_hash);
        entry.entry_hash = entry.compute_hash();
        let env = CloudEventEnvelope {
            id: Uuid::now_v7().to_string(),
            source: "chaski://auth/audit".to_owned(),
            specversion: "1.0".to_owned(),
            event_type: "chaski.audit.security".to_owned(),
            datacontenttype: "application/json".to_owned(),
            payload: serde_json::to_vec(entry)?.into(),
            partition_key: "audit-chain".to_owned(),
            sender: entry.actor.clone(),
            ..CloudEventEnvelope::default()
        };
        // On failure the tip stays unset and is read back from the stream next time, because the
        // write may or may not have reached the log.
        self.broker
            .publish("default", SECURITY_AUDIT_STREAM, env)
            .await?;
        tip.next_seq += 1;
        tip.last_hash.clone_from(&entry.entry_hash);
        *guard = Some(tip);
        drop(guard);
        Ok(())
    }

    /// Reads the most recent `limit` audit entries (at most 500), oldest first.
    ///
    /// # Errors
    /// Returns [`AuthError::Broker`] or [`AuthError::Json`].
    pub async fn read_entries(&self, limit: usize) -> AuthResult<Vec<AuditEntry>> {
        let end = self.end_sequence().await?;
        if end == 0 {
            return Ok(Vec::new());
        }
        let limit = limit.clamp(1, PAGE);
        let from = end.saturating_sub(limit as u64) + 1;
        let page = self.read_page(from, limit).await?;
        Ok(page.into_iter().map(|(_, entry)| entry).collect())
    }

    /// Reads and cryptographically verifies the entire `_sys.audit.security` chain.
    ///
    /// # Errors
    /// Returns [`AuthError::AuditTampered`] if verification fails, or storage errors.
    pub async fn verify_stored_chain(&self) -> AuthResult<AuditVerifyReport> {
        let end = self.end_sequence().await?;
        let mut cursor = ChainCursor::genesis();
        let mut from = 1;
        while from <= end {
            let page = self.read_page(from, PAGE).await?;
            let Some((last, _)) = page.last() else {
                return Err(AuthError::AuditTampered {
                    sequence: cursor.checked + 1,
                    reason: format!("entries from offset {from} to {end} are missing"),
                });
            };
            from = last + 1;
            for (_, entry) in &page {
                cursor
                    .accept(entry)
                    .map_err(|reason| AuthError::AuditTampered {
                        sequence: entry.seq,
                        reason,
                    })?;
            }
        }
        Ok(cursor.report(None))
    }
}
