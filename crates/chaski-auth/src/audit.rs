//! Tamper-evident hash-chained security audit log (`_sys.audit.security`).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use chaski_core::{Broker, now_ns};
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{OnceCell, mpsc, oneshot};
use tracing::warn;
use uuid::Uuid;

use crate::error::{AuthError, AuthResult};

/// Default bounded queue capacity for the dedicated batched audit writer.
pub const DEFAULT_AUDIT_QUEUE_CAPACITY: usize = 512;

/// Default maximum audit entries coalesced into a single durable batch write.
pub const DEFAULT_AUDIT_MAX_BATCH: usize = 64;

/// Governs how audit write failures or queue backpressure are handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditPolicy {
    /// Log a warning and allow the request to proceed if audit persistence fails.
    BestEffort,
    /// Fail closed (reject the operation) whenever audit backpressure triggers or durable
    /// persistence fails — required for regulated environments.
    Mandatory,
}

impl AuditPolicy {
    /// Loads [`AuditPolicy`] from `CHASKI_AUDIT_POLICY` (`"mandatory"` or `"best_effort"`).
    #[must_use]
    pub fn from_env() -> Self {
        if std::env::var("CHASKI_AUDIT_POLICY")
            .is_ok_and(|v| v.trim().eq_ignore_ascii_case("mandatory"))
        {
            Self::Mandatory
        } else {
            Self::BestEffort
        }
    }
}

/// Live operational telemetry for the dedicated batched audit writer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditStats {
    /// Active audit policy (`best_effort` or `mandatory`).
    pub policy: AuditPolicy,
    /// Configured bounded queue capacity.
    pub queue_capacity: usize,
    /// Configured maximum entries per durable batch.
    pub max_batch_size: usize,
    /// Total durable batches committed via `append_audit_batch`.
    pub batches_committed: u64,
    /// Total individual audit entries durably confirmed.
    pub entries_committed: u64,
    /// Requests rejected by bounded-queue backpressure before saturation.
    pub queue_rejected: u64,
    /// Durable batch write failures observed.
    pub write_failures: u64,
}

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

struct AuditCommand {
    actor: String,
    action: String,
    namespace: String,
    resource: String,
    event_type: String,
    outcome: String,
    reason: String,
    reply: oneshot::Sender<AuthResult<AuditEntry>>,
}

#[derive(Debug, Default)]
struct AuditCounters {
    batches_committed: AtomicU64,
    entries_committed: AtomicU64,
    queue_rejected: AtomicU64,
    write_failures: AtomicU64,
    mandatory: AtomicBool,
}

/// Dedicated batched, bounded-queue, hash-chained audit writer (`_sys.audit.security`).
///
/// Coalesces concurrent audit writes into ordered durable batches (1 `writev` + 1 `fdatasync`
/// per batch), confirms each caller individually only after durable batch commit, applies
/// explicit backpressure when the bounded queue saturates, and re-hydrates from disk after
/// restarts or interrupted batches.
pub struct AuditChain {
    broker: Arc<Broker>,
    queue_capacity: usize,
    max_batch_size: usize,
    tx: OnceCell<mpsc::Sender<AuditCommand>>,
    counters: Arc<AuditCounters>,
}

impl std::fmt::Debug for AuditChain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuditChain")
            .field("queue_capacity", &self.queue_capacity)
            .field("max_batch_size", &self.max_batch_size)
            .field("policy", &self.policy())
            .finish_non_exhaustive()
    }
}

impl AuditChain {
    /// Creates an [`AuditChain`] backed by `broker` with environment-configured policy and
    /// default bounded queue (`512`) and batch (`64`) sizing.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        let queue_capacity = std::env::var("CHASKI_AUDIT_QUEUE_CAPACITY")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|&n| n >= 1)
            .unwrap_or(DEFAULT_AUDIT_QUEUE_CAPACITY);
        let max_batch_size = std::env::var("CHASKI_AUDIT_MAX_BATCH")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|&n| n >= 1)
            .unwrap_or(DEFAULT_AUDIT_MAX_BATCH);
        Self::with_config(
            broker,
            queue_capacity,
            max_batch_size,
            AuditPolicy::from_env(),
        )
    }

    /// Creates an [`AuditChain`] with explicit queue capacity, max batch size, and [`AuditPolicy`].
    #[must_use]
    pub fn with_config(
        broker: Arc<Broker>,
        queue_capacity: usize,
        max_batch_size: usize,
        policy: AuditPolicy,
    ) -> Self {
        let counters = Arc::new(AuditCounters::default());
        counters
            .mandatory
            .store(policy == AuditPolicy::Mandatory, Ordering::Release);
        Self {
            broker,
            queue_capacity: queue_capacity.max(1),
            max_batch_size: max_batch_size.max(1),
            tx: OnceCell::new(),
            counters,
        }
    }

    /// Returns the active [`AuditPolicy`].
    #[must_use]
    pub fn policy(&self) -> AuditPolicy {
        if self.counters.mandatory.load(Ordering::Acquire) {
            AuditPolicy::Mandatory
        } else {
            AuditPolicy::BestEffort
        }
    }

    /// Updates the runtime [`AuditPolicy`] (`BestEffort` vs `Mandatory`).
    pub fn set_policy(&self, policy: AuditPolicy) {
        self.counters
            .mandatory
            .store(policy == AuditPolicy::Mandatory, Ordering::Release);
    }

    /// Returns a snapshot of batched audit writer metrics.
    #[must_use]
    pub fn stats(&self) -> AuditStats {
        AuditStats {
            policy: self.policy(),
            queue_capacity: self.queue_capacity,
            max_batch_size: self.max_batch_size,
            batches_committed: self.counters.batches_committed.load(Ordering::Relaxed),
            entries_committed: self.counters.entries_committed.load(Ordering::Relaxed),
            queue_rejected: self.counters.queue_rejected.load(Ordering::Relaxed),
            write_failures: self.counters.write_failures.load(Ordering::Relaxed),
        }
    }

    async fn sender(&self) -> &mpsc::Sender<AuditCommand> {
        self.tx
            .get_or_init(|| async {
                let (tx, rx) = mpsc::channel(self.queue_capacity);
                let broker = Arc::downgrade(&self.broker);
                let counters = Arc::clone(&self.counters);
                let max_batch = self.max_batch_size;
                tokio::spawn(run_audit_writer(broker, rx, max_batch, counters));
                tx
            })
            .await
    }

    /// Appends a new hash-chained entry via the dedicated batched writer, returning an error
    /// if the bounded queue is full (backpressure) or durable batch persistence fails.
    ///
    /// Callers receive confirmation individually only after the batch is durably flushed.
    ///
    /// # Errors
    /// Returns [`AuthError::AuditUnavailable`] on queue saturation or durable write failure.
    #[allow(clippy::too_many_arguments)]
    pub async fn try_append(
        &self,
        actor: &str,
        action: &str,
        namespace: &str,
        resource: &str,
        event_type: &str,
        outcome: &str,
        reason: &str,
    ) -> AuthResult<AuditEntry> {
        let tx = self.sender().await;
        let (reply_tx, reply_rx) = oneshot::channel();
        let cmd = AuditCommand {
            actor: actor.to_owned(),
            action: action.to_owned(),
            namespace: namespace.to_owned(),
            resource: resource.to_owned(),
            event_type: event_type.to_owned(),
            outcome: outcome.to_owned(),
            reason: reason.to_owned(),
            reply: reply_tx,
        };
        if tx.try_send(cmd).is_err() {
            self.counters.queue_rejected.fetch_add(1, Ordering::Relaxed);
            return Err(AuthError::AuditUnavailable(
                "audit writer queue saturated (backpressure)".to_owned(),
            ));
        }
        reply_rx.await.map_err(|_| {
            AuthError::AuditUnavailable("dedicated audit writer stopped unexpectedly".to_owned())
        })?
    }

    /// Appends a new hash-chained entry to `_sys.audit.security` (best-effort wrapper).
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
        match self
            .try_append(
                actor, action, namespace, resource, event_type, outcome, reason,
            )
            .await
        {
            Ok(entry) => entry,
            Err(err) => {
                warn!(error = %err, "failed to persist _sys.audit.security entry");
                AuditEntry {
                    seq: 0,
                    timestamp_ns: now_ns(),
                    actor: actor.to_owned(),
                    action: action.to_owned(),
                    namespace: namespace.to_owned(),
                    resource: resource.to_owned(),
                    event_type: event_type.to_owned(),
                    outcome: outcome.to_owned(),
                    reason: reason.to_owned(),
                    prev_hash: GENESIS_HASH.to_owned(),
                    entry_hash: String::new(),
                }
            }
        }
    }

    /// Reads up to `limit` audit entries from `_sys.audit.security`.
    ///
    /// # Errors
    /// Returns [`AuthError::Broker`] or [`AuthError::Json`].
    pub async fn read_entries(&self, limit: usize) -> AuthResult<Vec<AuditEntry>> {
        let mut all = read_all_entries_from_broker(&self.broker).await?;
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
        let entries = read_all_entries_from_broker(&self.broker).await?;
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

async fn read_all_entries_from_broker(broker: &Broker) -> AuthResult<Vec<AuditEntry>> {
    const PAGE: usize = 500;
    let mut from_seq = 1u64;
    let mut out: Vec<(u64, AuditEntry)> = Vec::new();
    loop {
        let deliveries = match broker
            .read_events("default", SECURITY_AUDIT_STREAM, from_seq, PAGE)
            .await
        {
            Ok(d) => d,
            Err(chaski_core::BrokerError::StreamNotFound { .. }) => break,
            Err(err) => return Err(AuthError::Broker(err)),
        };
        if deliveries.is_empty() {
            break;
        }
        let mut max_stream_seq = from_seq;
        for d in deliveries {
            if d.sequence > max_stream_seq {
                max_stream_seq = d.sequence;
            }
            if let Some(env) = d.event {
                let entry: AuditEntry = serde_json::from_slice(&env.payload)?;
                out.push((d.sequence, entry));
            }
        }
        // Advance past the highest log offset seen (never stop early on byte-limited short pages).
        from_seq = max_stream_seq.saturating_add(1);
    }
    // Preserve physical log offset order so sequence tampering/reordering is caught by verify_audit_chain.
    out.sort_by_key(|(offset, _)| *offset);
    Ok(out.into_iter().map(|(_, entry)| entry).collect())
}

#[allow(clippy::too_many_lines)]
async fn run_audit_writer(
    broker_weak: Weak<Broker>,
    mut rx: mpsc::Receiver<AuditCommand>,
    max_batch: usize,
    counters: Arc<AuditCounters>,
) {
    let mut state = ChainState {
        initialized: false,
        next_seq: 1,
        last_hash: GENESIS_HASH.to_owned(),
    };

    while let Some(first) = rx.recv().await {
        let Some(broker) = broker_weak.upgrade() else {
            let _ = first.reply.send(Err(AuthError::AuditUnavailable(
                "broker shutting down".to_owned(),
            )));
            break;
        };
        let mut batch = Vec::with_capacity(max_batch.min(64));
        batch.push(first);
        while batch.len() < max_batch {
            match rx.try_recv() {
                Ok(next) => batch.push(next),
                Err(_) => break,
            }
        }

        // Hydrate tip from disk on first write or after any interrupted/failed batch.
        if !state.initialized {
            match read_all_entries_from_broker(&broker).await {
                Ok(existing) => {
                    if let Some(last) = existing.last() {
                        state.next_seq = last.seq.saturating_add(1);
                        state.last_hash.clone_from(&last.entry_hash);
                    } else {
                        state.next_seq = 1;
                        GENESIS_HASH.clone_into(&mut state.last_hash);
                    }
                    state.initialized = true;
                }
                Err(err) => {
                    counters.write_failures.fetch_add(1, Ordering::Relaxed);
                    let msg = format!("failed to hydrate audit chain from disk: {err}");
                    for cmd in batch {
                        let _ = cmd
                            .reply
                            .send(Err(AuthError::AuditUnavailable(msg.clone())));
                    }
                    continue;
                }
            }
        }

        // Build hash-chained entries in strict FIFO order without mutating `state` until commit succeeds.
        let mut next_seq = state.next_seq;
        let mut prev_hash = state.last_hash.clone();
        let mut entries = Vec::with_capacity(batch.len());
        let mut envelopes = Vec::with_capacity(batch.len());

        for cmd in &batch {
            let mut entry = AuditEntry {
                seq: next_seq,
                timestamp_ns: now_ns(),
                actor: cmd.actor.clone(),
                action: cmd.action.clone(),
                namespace: cmd.namespace.clone(),
                resource: cmd.resource.clone(),
                event_type: cmd.event_type.clone(),
                outcome: cmd.outcome.clone(),
                reason: cmd.reason.clone(),
                prev_hash: prev_hash.clone(),
                entry_hash: String::new(),
            };
            entry.entry_hash = entry.compute_hash();
            prev_hash.clone_from(&entry.entry_hash);
            next_seq = next_seq.saturating_add(1);

            let payload = serde_json::to_vec(&entry).unwrap_or_default();
            envelopes.push(CloudEventEnvelope {
                id: Uuid::now_v7().to_string(),
                source: "chaski://auth/audit".to_owned(),
                specversion: "1.0".to_owned(),
                event_type: "chaski.audit.security".to_owned(),
                datacontenttype: "application/json".to_owned(),
                payload: payload.into(),
                partition_key: "audit-chain".to_owned(),
                sender: cmd.actor.clone(),
                ..CloudEventEnvelope::default()
            });
            entries.push(entry);
        }

        // Single durable writev + fdatasync for the entire batch.
        match broker
            .append_audit_batch("default", SECURITY_AUDIT_STREAM, envelopes)
            .await
        {
            Ok(_) => {
                state.next_seq = next_seq;
                state.last_hash = prev_hash;
                counters.batches_committed.fetch_add(1, Ordering::Relaxed);
                counters
                    .entries_committed
                    .fetch_add(entries.len() as u64, Ordering::Relaxed);
                // Individual confirmation ONLY after durable batch persistence.
                for (cmd, entry) in batch.into_iter().zip(entries) {
                    let _ = cmd.reply.send(Ok(entry));
                }
            }
            Err(err) => {
                // Interrupted batch recovery: force re-hydration from disk on next batch.
                state.initialized = false;
                counters.write_failures.fetch_add(1, Ordering::Relaxed);
                let msg = format!("durable audit batch write failed: {err}");
                warn!(error = %err, batch_size = batch.len(), "audit batch commit failed");
                for cmd in batch {
                    let _ = cmd
                        .reply
                        .send(Err(AuthError::AuditUnavailable(msg.clone())));
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use chaski_core::Broker;
    use tempfile::tempdir;

    #[tokio::test]
    async fn batched_audit_writer_preserves_order_and_coalesces_concurrent_writes() {
        let dir = tempdir().expect("tempdir");
        let broker = Broker::open(dir.path()).expect("open broker");
        let audit = Arc::new(AuditChain::with_config(
            broker,
            256,
            64,
            AuditPolicy::Mandatory,
        ));

        let mut handles = Vec::new();
        for i in 0..80 {
            let a = Arc::clone(&audit);
            handles.push(tokio::spawn(async move {
                a.try_append(
                    &format!("agent:w-{i}"),
                    "publish",
                    "default",
                    "orders",
                    "order.created",
                    "allow",
                    "concurrent test",
                )
                .await
            }));
        }

        let mut seqs = Vec::new();
        for h in handles {
            let entry = h.await.expect("join").expect("audit commit");
            seqs.push(entry.seq);
        }
        seqs.sort_unstable();
        assert_eq!(seqs, (1..=80).collect::<Vec<u64>>());

        let report = audit.verify_stored_chain().await.expect("verify chain");
        assert!(report.valid);
        assert_eq!(report.entries_checked, 80);

        let stats = audit.stats();
        assert_eq!(stats.entries_committed, 80);
        assert!(
            stats.batches_committed < 80,
            "expected coalescing into fewer batches than entries, got {}",
            stats.batches_committed
        );
    }

    #[tokio::test]
    async fn bounded_audit_queue_applies_backpressure_under_saturation() {
        let dir = tempdir().expect("tempdir");
        let broker = Broker::open(dir.path()).expect("open broker");
        // Tiny queue capacity of 1 with 32 simultaneous callers triggers deterministic backpressure.
        let audit = Arc::new(AuditChain::with_config(
            broker,
            1,
            1,
            AuditPolicy::Mandatory,
        ));

        let mut handles = Vec::new();
        for i in 0..32 {
            let a = Arc::clone(&audit);
            handles.push(tokio::spawn(async move {
                a.try_append(
                    &format!("agent:burst-{i}"),
                    "publish",
                    "default",
                    "orders",
                    "order.created",
                    "allow",
                    "burst",
                )
                .await
            }));
        }
        let mut ok_count = 0usize;
        let mut rejected_count = 0usize;
        for h in handles {
            match h.await.expect("join") {
                Ok(_) => ok_count += 1,
                Err(AuthError::AuditUnavailable(_)) => rejected_count += 1,
                Err(other) => panic!("unexpected error: {other}"),
            }
        }
        assert!(ok_count >= 1);
        assert!(rejected_count >= 1, "expected backpressure rejections");
        assert_eq!(audit.stats().queue_rejected, rejected_count as u64);

        // Chain on disk must remain 100% valid despite rejected burst entries.
        let report = audit.verify_stored_chain().await.expect("verify chain");
        assert!(report.valid);
        assert_eq!(report.entries_checked, ok_count);
    }

    #[tokio::test]
    async fn large_audit_chain_past_500_entries_verifies_after_restart() {
        let dir = tempdir().expect("tempdir");
        let big_reason = "r".repeat(3000);
        {
            let broker = Broker::open(dir.path()).expect("open broker 1");
            let audit = Arc::new(AuditChain::with_config(
                broker,
                1024,
                64,
                AuditPolicy::Mandatory,
            ));
            let mut handles = Vec::new();
            for i in 0..520 {
                let a = Arc::clone(&audit);
                let reason = format!("{big_reason}-{i}");
                handles.push(tokio::spawn(async move {
                    a.try_append(
                        "agent:large",
                        "publish",
                        "default",
                        "orders",
                        "order.created",
                        "allow",
                        &reason,
                    )
                    .await
                }));
            }
            for h in handles {
                h.await.expect("join").expect("audit commit");
            }
        }
        // Reopen on same directory and verify all 520 large entries across byte-limited pages
        {
            let broker = Broker::open(dir.path()).expect("open broker 2");
            let audit = AuditChain::with_config(broker, 256, 64, AuditPolicy::Mandatory);
            let report = audit.verify_stored_chain().await.expect("verify 520");
            assert!(report.valid);
            assert_eq!(report.entries_checked, 520);
            let next = audit
                .try_append(
                    "agent:large",
                    "publish",
                    "default",
                    "orders",
                    "order.created",
                    "allow",
                    "post-restart",
                )
                .await
                .expect("post-restart append");
            assert_eq!(next.seq, 521);
            let report2 = audit.verify_stored_chain().await.expect("verify 521");
            assert!(report2.valid);
            assert_eq!(report2.entries_checked, 521);
        }
    }
}
