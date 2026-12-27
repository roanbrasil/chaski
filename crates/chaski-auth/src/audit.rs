//! Tamper-evident hash-chained security audit log (`_sys.audit.security`).

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use std::time::Instant;

use chaski_core::{Broker, BrokerError, now_ns};
use chaski_log::{FsyncPolicy, LogError, StreamConfig};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::OnceLock;
use tokio::sync::{mpsc, oneshot};
use tracing::error;

use crate::error::{AuthError, AuthResult};

/// Default bounded queue capacity for the dedicated batched audit writer.
pub const DEFAULT_AUDIT_QUEUE_CAPACITY: usize = 256;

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
    sender: OnceLock<mpsc::Sender<Request>>,
}

#[derive(Debug)]
enum Request {
    Store(Box<Pending>),
    /// Answered once every earlier entry has been handled.
    Barrier(oneshot::Sender<()>),
}

#[derive(Debug)]
struct Pending {
    entry: AuditEntry,
    queued: Instant,
    /// `None` if nobody waits. Such entries are synced in the background.
    done: Option<oneshot::Sender<AuthResult<AuditEntry>>>,
}

const QUEUE: usize = DEFAULT_AUDIT_QUEUE_CAPACITY;
const BATCH: usize = DEFAULT_AUDIT_MAX_BATCH;
static BATCHES: AtomicU64 = AtomicU64::new(0);
static REFUSED: AtomicU64 = AtomicU64::new(0);
const PAGE: usize = 500;
/// How often a batch follows a chain that grew in the meantime.
const MOVED_ATTEMPTS: u32 = 5;

static LOCKS: AtomicU64 = AtomicU64::new(0);
static WAIT_US: AtomicU64 = AtomicU64::new(0);
static APPEND_US: AtomicU64 = AtomicU64::new(0);
static ERRORS: AtomicU64 = AtomicU64::new(0);

/// Process-wide security audit counters, independent of tenant and transport.
#[derive(Clone, Copy, Debug)]
pub struct AuditTiming {
    /// Number of attempted batches.
    pub batches: u64,
    /// Requests refused before saturation.
    pub refused: u64,
    /// Entries dequeued by the writer (legacy lock counter).
    pub locks: u64,
    /// Elapsed microseconds waiting for the writer.
    pub wait_us: u64,
    /// Elapsed microseconds in completed attempts, including queue wait.
    pub append_us: u64,
    /// Failed attempts to link or persist an audit record.
    pub failures: u64,
}

/// Read independent cumulative counters. In-flight attempts may span two scrapes.
#[must_use]
pub fn audit_timing() -> AuditTiming {
    AuditTiming {
        batches: BATCHES.load(Relaxed),
        refused: REFUSED.load(Relaxed),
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
            sender: OnceLock::new(),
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
        let mut page = self
            .broker
            .read_events("default", SECURITY_AUDIT_STREAM, from, limit)
            .await?;
        // History is timestamp ordered. The single audit partition is ordered by offset,
        // even when the host clock steps backwards.
        page.sort_unstable_by_key(|d| d.sequence);
        page.into_iter()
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
            if last.1.seq != end || last.1.compute_hash() != last.1.entry_hash {
                return Err(AuthError::Storage("invalid audit tip".into()));
            }
            return Ok(ChainState {
                next_seq: last.1.seq + 1,
                last_hash: last.1.entry_hash,
            });
        }
        let mut cfg = StreamConfig::new("default", SECURITY_AUDIT_STREAM);
        cfg.schemaless = true;
        match self.broker.create_stream_replicated(cfg).await {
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
    /// Sequence zero indicates a failed or refused attempt. The chain only advances once the entry is stored. Entries are written in chain order.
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
        self.append_checked(
            actor, action, namespace, resource, event_type, outcome, reason, true,
        )
        .await
        .0
    }

    /// Appends an entry. With `wait`, returns after it is on disk. Without, returns once it is
    /// queued, and the result only tells whether the queue took it.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn append_checked(
        &self,
        actor: &str,
        action: &str,
        namespace: &str,
        resource: &str,
        event_type: &str,
        outcome: &str,
        reason: &str,
        wait: bool,
    ) -> (AuditEntry, AuthResult<()>) {
        let entry = AuditEntry {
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
        let sender = self.sender.get_or_init(|| {
            let (tx, rx) = mpsc::channel(QUEUE);
            tokio::spawn(Self::write_loop(Arc::downgrade(&self.broker), rx));
            tx
        });
        let (done, rx) = oneshot::channel();
        let done = wait.then_some(done);
        let size = actor.len()
            + action.len()
            + namespace.len()
            + resource.len()
            + event_type.len()
            + outcome.len()
            + reason.len();
        // Reserve headroom for simultaneous producers. Never park a second queue of senders.
        let failure = if size > 65_536
            || sender.capacity() <= QUEUE / 8
            || sender
                .try_send(Request::Store(Box::new(Pending {
                    entry: entry.clone(),
                    queued: started,
                    done,
                })))
                .is_err()
        {
            REFUSED.fetch_add(1, Relaxed);
            None
        } else if !wait {
            return (entry, Ok(()));
        } else {
            match rx.await {
                Ok(Ok(stored)) => return (stored, Ok(())),
                Ok(Err(error)) => Some(error),
                Err(_) => None,
            }
        };
        ERRORS.fetch_add(1, Relaxed);
        APPEND_US.fetch_add(micros(started), Relaxed);
        (
            entry,
            Err(failure.unwrap_or_else(|| AuthError::Storage("security audit unavailable".into()))),
        )
    }

    async fn write_loop(broker: std::sync::Weak<Broker>, mut rx: mpsc::Receiver<Request>) {
        let mut state = None;
        let mut requests = Vec::with_capacity(BATCH);
        let mut batch = Vec::with_capacity(BATCH);
        // Dropped, and so answered, after the entries queued before them.
        let mut barriers = Vec::new();
        while rx.recv_many(&mut requests, BATCH).await > 0 {
            for request in requests.drain(..) {
                match request {
                    Request::Store(pending) => batch.push(*pending),
                    Request::Barrier(done) => barriers.push(done),
                }
            }
            if batch.is_empty() {
                barriers.clear();
                continue;
            }
            let Some(node) = broker.upgrade() else { break };
            for request in &batch {
                WAIT_US.fetch_add(micros(request.queued), Relaxed);
            }
            LOCKS.fetch_add(batch.len() as u64, Relaxed);
            BATCHES.fetch_add(1, Relaxed);
            // Forget the speculative tip on every error, including ambiguous disk outcomes.
            match Self::new(node).store_batch(state.take(), &mut batch).await {
                Ok(tip) => state = Some(tip),
                Err(err) => {
                    error!(error=%err,"security audit batch failed");
                    let capacity = match &err {
                        AuthError::Broker(chaski_core::BrokerError::Log(source)) => {
                            source.capacity()
                        }
                        _ => None,
                    };
                    for request in batch.drain(..) {
                        let cause = capacity.map_or_else(
                            || AuthError::Storage("security audit unavailable".into()),
                            AuthError::AuditCapacity,
                        );
                        if let Some(done) = request.done {
                            let _ = done.send(Err(cause));
                        } else {
                            ERRORS.fetch_add(1, Relaxed);
                        }
                    }
                    barriers.clear();
                    continue;
                }
            }
            for request in batch.drain(..) {
                APPEND_US.fetch_add(micros(request.queued), Relaxed);
                if let Some(done) = request.done {
                    let _ = done.send(Ok(request.entry));
                }
            }
            barriers.clear();
        }
    }

    /// Stores the batch behind the last entry. A batch that got no answer earlier can still be
    /// stored and move that entry. The members then store nothing of this batch, and it continues
    /// from the new last entry.
    async fn store_batch(
        &self,
        mut state: Option<ChainState>,
        batch: &mut [Pending],
    ) -> AuthResult<ChainState> {
        let mut attempts = MOVED_ATTEMPTS;
        loop {
            match self.try_store_batch(state.take(), batch).await {
                Err(AuthError::Broker(BrokerError::Log(LogError::SequenceMoved { .. })))
                    if attempts > 0 =>
                {
                    attempts -= 1;
                }
                outcome => return outcome,
            }
        }
    }

    async fn try_store_batch(
        &self,
        state: Option<ChainState>,
        batch: &mut [Pending],
    ) -> AuthResult<ChainState> {
        // Another member may have extended the chain while this node was not the leader.
        self.broker.ready_leader().await?;
        let state = match state {
            Some(tip) if self.broker.raft().is_some() => {
                (self.end_sequence().await? + 1 == tip.next_seq).then_some(tip)
            }
            state => state,
        };
        let mut tip = match state {
            Some(tip) => tip,
            None => self.recover_tip().await?,
        };
        let policy = if batch.iter().any(|request| request.done.is_some()) {
            FsyncPolicy::Always
        } else {
            FsyncPolicy::default()
        };
        let first = tip.next_seq;
        let mut records = Vec::with_capacity(batch.len());
        for request in batch {
            let entry = &mut request.entry;
            entry.seq = tip.next_seq;
            entry.prev_hash.clone_from(&tip.last_hash);
            entry.entry_hash = entry.compute_hash();
            records.push((entry.actor.clone(), serde_json::to_vec(entry)?));
            tip.next_seq += 1;
            tip.last_hash.clone_from(&entry.entry_hash);
        }
        self.broker
            .append_security_audit(first, records, policy)
            .await?;
        Ok(tip)
    }

    /// Waits until every entry queued so far has been handled.
    pub async fn drain(&self) {
        if let Some(sender) = self.sender.get() {
            let (done, handled) = oneshot::channel();
            if sender.send(Request::Barrier(done)).await.is_ok() {
                // The writer answers by dropping the sender.
                let _ = handled.await;
            }
        }
    }

    /// Reads the most recent `limit` audit entries (at most 500), oldest first.
    ///
    /// # Errors
    /// Returns [`AuthError::Broker`] or [`AuthError::Json`].
    pub async fn read_entries(&self, limit: usize) -> AuthResult<Vec<AuditEntry>> {
        self.drain().await;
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
        self.drain().await;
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
