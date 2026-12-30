//! Replicated log: [`RaftNode`], [`RaftLogStore`] and [`RaftSequencer`].
//!
//! Elections, replication, commit and log purge come from [`openraft`]. This module supplies what
//! openraft asks of an application: the journal (`journal`), the state machine over
//! [`EmbeddedLogStore`] and the [`ApplyHook`] (`machine`), and the peer transport (`network`).

mod capture;
mod journal;
mod machine;
mod network;
mod node;
#[cfg(test)]
mod storage_tests;
mod types;
mod wire;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use crate::error::{LogError, LogResult};
use crate::snapshot::StoreExport;
use crate::store::{LogStore, Sequencer};
use crate::types::{
    AppendReceipt, CompactionStats, FsyncPolicy, LogRecord, PartitionStats, StoredRecord, StreamId,
};

pub use capture::SnapshotReport;
pub(crate) use capture::restore_journal;
pub use node::{Append, RaftNode};
pub use types::{
    AppendEntriesRequest, AppendEntriesResponse, Applied, LeaderTerm, Proposal, RequestVoteRequest,
    RequestVoteResponse, TypeConfig,
};

/// Unique Raft cluster node identifier.
pub type NodeId = u64;

/// Raft node role in the consensus state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RaftRole {
    /// Passive replica receiving `AppendEntries` from a leader.
    Follower,
    /// Soliciting votes to become leader in a new term.
    Candidate,
    /// Active cluster leader accepting writes and replicating to quorum.
    Leader,
}

/// Serializable record payload carried inside a replicated [`RaftEntry`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicatedRecord {
    /// Partition key bytes.
    #[serde(with = "wire")]
    pub key: Vec<u8>,
    /// Encoded envelope headers.
    #[serde(with = "wire")]
    pub headers: Vec<u8>,
    /// Opaque payload bytes.
    #[serde(with = "wire")]
    pub payload: Vec<u8>,
    /// Timestamp in nanoseconds.
    pub timestamp_ns: i64,
    /// Optional TTL in milliseconds.
    #[serde(default)]
    pub ttl_ms: u64,
    /// Optional delayed delivery timestamp in nanoseconds.
    #[serde(default)]
    pub deliver_at_ns: i64,
}

impl From<&LogRecord> for ReplicatedRecord {
    fn from(r: &LogRecord) -> Self {
        Self {
            key: r.key.to_vec(),
            headers: r.headers.to_vec(),
            payload: r.payload.to_vec(),
            timestamp_ns: r.timestamp_ns,
            ttl_ms: r.ttl_ms,
            deliver_at_ns: r.deliver_at_ns,
        }
    }
}

impl From<&ReplicatedRecord> for LogRecord {
    fn from(r: &ReplicatedRecord) -> Self {
        Self {
            key: Bytes::from(r.key.clone()),
            headers: Bytes::from(r.headers.clone()),
            payload: Bytes::from(r.payload.clone()),
            timestamp_ns: r.timestamp_ns,
            ttl_ms: r.ttl_ms,
            deliver_at_ns: r.deliver_at_ns,
        }
    }
}

/// Identity of an append that may be proposed more than once.
///
/// Every node decides from the log prefix alone whether an entry repeats an earlier
/// one, so all nodes store the record once and agree on the outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DedupKey {
    /// Caller-chosen identity, for example an event ID.
    pub key: String,
    /// Digest of the content. A repetition with another digest is a conflict.
    pub digest: String,
}

/// Replicated command applied deterministically to every node's [`EmbeddedLogStore`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftCommand {
    /// Append a batch of records to `(stream, partition)`.
    AppendBatch {
        /// Target stream.
        stream: StreamId,
        /// Target partition.
        partition: u32,
        /// Fsync durability policy.
        fsync: FsyncPolicy,
        /// Records to append.
        records: Vec<ReplicatedRecord>,
        /// Opaque caller context handed to the [`ApplyHook`] on every node.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context: Option<String>,
        /// Repetition guard: the first entry with a key for a stream is stored, later ones
        /// repeat its receipt, or conflict when their digest differs.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dedup: Option<DedupKey>,
        /// The records are stored only if the first one gets this sequence. Every node decides
        /// that at the same position of the log.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        first: Option<u64>,
    },
    /// Opaque control command interpreted only by the [`ApplyHook`].
    Control {
        /// Command discriminator chosen by the hook owner.
        kind: String,
        /// Command body chosen by the hook owner.
        body: String,
    },
}

impl RaftCommand {
    fn approx_bytes(&self) -> usize {
        match self {
            Self::AppendBatch { records, .. } => records
                .iter()
                .map(|r| r.key.len() + r.headers.len() + r.payload.len() + 64)
                .sum(),
            Self::Control { kind, body } => kind.len() + body.len(),
        }
    }
}

/// Largest payload of one replicated entry. A larger one is refused before it enters the log,
/// where an entry that no peer accepts would block every later one.
pub const MAX_ENTRY_BYTES: usize = 64 * 1024 * 1024;

/// Side effects applied on every node after an entry commits.
///
/// The hook must be idempotent. After a restart every entry above
/// [`ApplyHook::applied_index`] is delivered again. Entries that openraft adds on its own
/// (membership and the empty entry of a new leader) are not delivered.
#[async_trait]
pub trait ApplyHook: Send + Sync + std::fmt::Debug {
    /// Highest Raft index whose side effects are durable in the hook's own storage.
    ///
    /// # Errors
    /// Returns a storage error when the index cannot be read.
    fn applied_index(&self) -> LogResult<u64> {
        Ok(0)
    }

    /// Applies the side effects of one committed entry.
    ///
    /// `receipt` carries the assigned sequences for a stored append and is `None`
    /// for a control command and for an append that repeated an earlier one.
    ///
    /// # Errors
    /// A failure marks the node as faulted until it restarts and replays.
    async fn applied(
        &self,
        index: u64,
        command: &RaftCommand,
        receipt: Option<&AppendReceipt>,
    ) -> LogResult<()>;

    /// Fixes the state that the hook built from the entries delivered so far, for a snapshot.
    /// No entry is applied meanwhile, so the time this takes delays every writer.
    ///
    /// # Errors
    /// Fails if some of the state cannot be exported. The default does, because state that is
    /// left out would be lost on restore.
    async fn export(&self) -> LogResult<Vec<StoreExport>> {
        Err(LogError::Raft(
            "this node's state cannot be exported".to_owned(),
        ))
    }
}

/// Timing and batching limits of one Raft node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RaftTiming {
    /// Interval between leader heartbeats sent by the background driver, and the pause before a
    /// failed replication is tried again.
    pub heartbeat: Duration,
    /// Lower bound of the randomized election timeout. The upper bound is twice this value and is
    /// also the leader lease: a member that heard from a leader within it votes for nobody else.
    pub election_min: Duration,
    /// Deadline of a single peer RPC.
    pub rpc_timeout: Duration,
    /// Deadline for one proposal to reach quorum.
    pub commit_timeout: Duration,
    /// Maximum entries carried by one `AppendEntries` RPC.
    pub max_batch_entries: usize,
    /// Approximate maximum payload bytes carried by one `AppendEntries` RPC.
    pub max_batch_bytes: usize,
    /// Applied entries each node keeps in its log before dropping the older ones; `None` keeps
    /// everything. Entries go only up to the lowest index every member has matched, so a member
    /// that is down holds compaction back. A member that loses its journal after a compaction
    /// cannot be caught up until snapshots can be transferred.
    pub retain_entries: Option<u64>,
}

impl Default for RaftTiming {
    fn default() -> Self {
        Self {
            heartbeat: Duration::from_millis(50),
            election_min: Duration::from_millis(300),
            rpc_timeout: Duration::from_secs(1),
            commit_timeout: Duration::from_secs(5),
            max_batch_entries: 512,
            max_batch_bytes: 4 * 1024 * 1024,
            retain_entries: None,
        }
    }
}

/// Single entry in the Raft consensus log.
///
/// Index 0 holds the cluster membership and each new leader adds one empty entry, so the first
/// command of a new cluster has index 2. Both kinds are [`RaftCommand::Control`] entries whose
/// kind starts with `raft.`; the [`ApplyHook`] never sees them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftEntry {
    /// Monotonic Raft log index.
    pub index: u64,
    /// Raft term when this entry was created by the leader.
    pub term: LeaderTerm,
    /// Replicated state-machine command, shared by every copy of the entry in this process.
    pub command: Arc<RaftCommand>,
}

/// Public snapshot of a Raft node's current cluster state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterStatus {
    /// Local node ID.
    pub node_id: NodeId,
    /// Current Raft role.
    pub role: RaftRole,
    /// Current Raft term.
    pub current_term: u64,
    /// Current leader ID, if known.
    pub leader_id: Option<NodeId>,
    /// Highest committed Raft log index.
    pub commit_index: u64,
    /// Highest Raft log index applied to the local [`EmbeddedLogStore`].
    pub last_applied: u64,
    /// Entries held in the Raft log, from `log_base + 1` on.
    pub log_len: usize,
    /// Index of the last entry dropped from the front of the log; 0 while none was.
    #[serde(default)]
    pub log_base: u64,
    /// Highest index durable in the local consensus journal.
    #[serde(default)]
    pub durable_index: u64,
    /// Highest index each peer is known to hold (leader only).
    #[serde(default)]
    pub match_index: std::collections::BTreeMap<NodeId, u64>,
    /// Configured peer node IDs (excluding self).
    pub peers: Vec<NodeId>,
}

/// Pluggable peer-to-peer RPC transport for Raft messages.
///
/// Every member must run the same message version: the messages of the engine that preceded
/// openraft are not understood.
#[async_trait]
pub trait RaftTransport: Send + Sync + std::fmt::Debug {
    /// Sends a `RequestVote` RPC to `target`.
    async fn request_vote(
        &self,
        target: NodeId,
        req: RequestVoteRequest,
    ) -> LogResult<RequestVoteResponse>;

    /// Sends an `AppendEntries` RPC to `target`.
    async fn append_entries(
        &self,
        target: NodeId,
        req: AppendEntriesRequest,
    ) -> LogResult<AppendEntriesResponse>;
}

/// No-op single-node transport (used when a node runs standalone with no peers).
#[derive(Debug, Default)]
pub struct SingleNodeTransport;

#[async_trait]
impl RaftTransport for SingleNodeTransport {
    async fn request_vote(
        &self,
        target: NodeId,
        _req: RequestVoteRequest,
    ) -> LogResult<RequestVoteResponse> {
        Err(LogError::Raft(format!(
            "single-node transport cannot reach peer {target}"
        )))
    }

    async fn append_entries(
        &self,
        target: NodeId,
        _req: AppendEntriesRequest,
    ) -> LogResult<AppendEntriesResponse> {
        Err(LogError::Raft(format!(
            "single-node transport cannot reach peer {target}"
        )))
    }
}

/// In-memory multi-node Raft network with deterministic network partition simulation
/// (`isolate` / `heal`) for testing failover, catch-up, and split-brain safety.
#[derive(Debug, Default)]
pub struct InMemoryRaftNetwork {
    nodes: RwLock<HashMap<NodeId, Arc<RaftNode>>>,
    isolated: RwLock<HashSet<NodeId>>,
}

impl InMemoryRaftNetwork {
    /// Creates an empty in-memory Raft network.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `node` in this in-memory network.
    pub async fn register(&self, node: Arc<RaftNode>) {
        self.nodes.write().await.insert(node.node_id(), node);
    }

    /// Simulates a full network partition isolating `node_id` from all peers.
    pub async fn isolate(&self, node_id: NodeId) {
        self.isolated.write().await.insert(node_id);
    }

    /// Heals a previously isolated node so it can communicate with peers again.
    pub async fn heal(&self, node_id: NodeId) {
        self.isolated.write().await.remove(&node_id);
    }

    async fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        let guard = self.isolated.read().await;
        guard.contains(&from) || guard.contains(&to)
    }
}

/// Per-node view over an [`InMemoryRaftNetwork`] so `isolate(sender)` also blocks outbound RPCs.
#[derive(Debug)]
pub struct InMemoryNodeTransport {
    from: NodeId,
    network: Arc<InMemoryRaftNetwork>,
}

impl InMemoryNodeTransport {
    /// Creates a transport handle for node `from` attached to `network`.
    #[must_use]
    pub fn new(from: NodeId, network: Arc<InMemoryRaftNetwork>) -> Self {
        Self { from, network }
    }
}

#[async_trait]
impl RaftTransport for InMemoryNodeTransport {
    async fn request_vote(
        &self,
        target: NodeId,
        req: RequestVoteRequest,
    ) -> LogResult<RequestVoteResponse> {
        if self.network.is_blocked(self.from, target).await {
            return Err(LogError::Raft(format!(
                "network partition between {} and {target}",
                self.from
            )));
        }
        let peer = self
            .network
            .nodes
            .read()
            .await
            .get(&target)
            .cloned()
            .ok_or_else(|| LogError::Raft(format!("unknown peer {target}")))?;
        Ok(peer.handle_request_vote(req).await)
    }

    async fn append_entries(
        &self,
        target: NodeId,
        req: AppendEntriesRequest,
    ) -> LogResult<AppendEntriesResponse> {
        if self.network.is_blocked(self.from, target).await {
            return Err(LogError::Raft(format!(
                "network partition between {} and {target}",
                self.from
            )));
        }
        let peer = self
            .network
            .nodes
            .read()
            .await
            .get(&target)
            .cloned()
            .ok_or_else(|| LogError::Raft(format!("unknown peer {target}")))?;
        Ok(peer.handle_append_entries(req).await)
    }
}

/// [`Sequencer`] implementation backed by a [`RaftNode`]'s live `current_term`.
#[derive(Debug)]
pub struct RaftSequencer {
    node: Arc<RaftNode>,
    counters: StdMutex<HashMap<(StreamId, u32), u64>>,
}

impl RaftSequencer {
    /// Creates a [`RaftSequencer`] bound to `node`.
    #[must_use]
    pub fn new(node: Arc<RaftNode>) -> Self {
        Self {
            node,
            counters: StdMutex::new(HashMap::new()),
        }
    }
}

impl Sequencer for RaftSequencer {
    fn reserve(&self, stream: &StreamId, partition: u32, count: u64) -> (u64, u64) {
        let mut guard = self
            .counters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.entry((stream.clone(), partition)).or_insert(1);
        let first = *entry;
        *entry = first.saturating_add(count);
        (self.node.current_term(), first)
    }

    fn seed(&self, stream: &StreamId, partition: u32, next_sequence: u64) {
        let mut guard = self
            .counters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.entry((stream.clone(), partition)).or_insert(1);
        if next_sequence > *entry {
            *entry = next_sequence;
        }
    }
}

/// Drop-in [`LogStore`] implementation that replicates every `append` through Raft quorum
/// consensus before applying to the underlying [`EmbeddedLogStore`].
#[derive(Debug)]
pub struct RaftLogStore {
    node: Arc<RaftNode>,
}

impl RaftLogStore {
    /// Wraps `node` as a replicated [`LogStore`].
    #[must_use]
    pub fn new(node: Arc<RaftNode>) -> Self {
        Self { node }
    }

    /// Returns the underlying [`RaftNode`].
    #[must_use]
    pub fn node(&self) -> &Arc<RaftNode> {
        &self.node
    }
}

#[async_trait]
impl LogStore for RaftLogStore {
    async fn append(
        &self,
        stream: &StreamId,
        partition: u32,
        fsync: FsyncPolicy,
        batch: Vec<LogRecord>,
    ) -> LogResult<AppendReceipt> {
        self.node
            .propose_append(stream.clone(), partition, fsync, batch)
            .await
    }

    async fn read(
        &self,
        stream: &StreamId,
        partition: u32,
        from_sequence: u64,
        max_records: usize,
        max_bytes: usize,
    ) -> LogResult<Vec<StoredRecord>> {
        self.node
            .store()
            .read(stream, partition, from_sequence, max_records, max_bytes)
            .await
    }

    async fn read_by_timestamp(
        &self,
        stream: &StreamId,
        partition: u32,
        from_timestamp_ns: i64,
        max_records: usize,
    ) -> LogResult<Vec<StoredRecord>> {
        self.node
            .store()
            .read_by_timestamp(stream, partition, from_timestamp_ns, max_records)
            .await
    }

    async fn enforce_retention(
        &self,
        stream: &StreamId,
        partition: u32,
        now_ns: i64,
        max_age_ms: u64,
        max_bytes: u64,
    ) -> LogResult<CompactionStats> {
        self.node
            .store()
            .enforce_retention(stream, partition, now_ns, max_age_ms, max_bytes)
            .await
    }

    async fn compact_by_key(
        &self,
        stream: &StreamId,
        partition: u32,
    ) -> LogResult<CompactionStats> {
        self.node.store().compact_by_key(stream, partition).await
    }

    async fn partition_stats(
        &self,
        stream: &StreamId,
        partition: u32,
    ) -> LogResult<PartitionStats> {
        self.node.store().partition_stats(stream, partition).await
    }

    async fn delete_stream_data(&self, stream: &StreamId) -> LogResult<()> {
        self.node.store().delete_stream_data(stream).await
    }
}
