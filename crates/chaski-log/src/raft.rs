//! Pure-Rust Raft Consensus engine, replicated [`RaftLogStore`], and [`RaftSequencer`].
//!
//! Plugs directly into Chaski's [`LogStore`] and [`Sequencer`] traits so multi-node Raft
//! replication is additive without rewriting upper broker layers.

mod compact;
mod durable;
mod snapshot;
mod wire;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock, watch};

use crate::embedded::EmbeddedLogStore;
use crate::error::{LogError, LogResult};
use crate::store::{LogStore, Sequencer};
use crate::types::{
    AppendReceipt, CompactionStats, FsyncPolicy, LogRecord, PartitionStats, StoredRecord, StreamId,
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

/// Result of applying one append entry.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Applied {
    Stored(AppendReceipt),
    Repeated(AppendReceipt),
    Conflict { expected: String, actual: String },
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

/// Side effects applied on every node after an entry commits.
///
/// The hook must be idempotent. After a restart every entry above
/// [`ApplyHook::applied_index`] is delivered again.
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
}

/// Timing and batching limits of one Raft node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RaftTiming {
    /// Interval between leader heartbeats sent by the background driver.
    pub heartbeat: Duration,
    /// Lower bound of the randomized election timeout. The upper bound is twice this value.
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftEntry {
    /// 1-based monotonic Raft log index.
    pub index: u64,
    /// Raft term when this entry was created by the leader.
    pub term: u64,
    /// Replicated state-machine command.
    pub command: RaftCommand,
}

/// Raft `RequestVote` RPC arguments.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteRequest {
    /// Candidate's term.
    pub term: u64,
    /// Candidate requesting the vote.
    pub candidate_id: NodeId,
    /// Index of candidate's last log entry.
    pub last_log_index: u64,
    /// Term of candidate's last log entry.
    pub last_log_term: u64,
}

/// Raft `RequestVote` RPC reply.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteResponse {
    /// Responder's `current_term` (for candidate to update itself).
    pub term: u64,
    /// `true` if the responder granted its vote.
    pub vote_granted: bool,
}

/// Raft `AppendEntries` RPC arguments (used for both heartbeats and replication).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesRequest {
    /// Leader's term.
    pub term: u64,
    /// Leader's node ID.
    pub leader_id: NodeId,
    /// Index of log entry immediately preceding new ones.
    pub prev_log_index: u64,
    /// Term of `prev_log_index` entry.
    pub prev_log_term: u64,
    /// Log entries to store (empty for heartbeat).
    pub entries: Vec<Arc<RaftEntry>>,
    /// Leader's `commit_index`.
    pub leader_commit: u64,
    /// Lowest index that every member has matched, as the leader knows it; `0` from a leader
    /// that does not send it. Entries above it may still be needed by some member.
    #[serde(default)]
    pub safe_index: u64,
}

/// Raft `AppendEntries` RPC reply.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesResponse {
    /// Responder's `current_term`.
    pub term: u64,
    /// `true` if follower contained an entry matching `prev_log_index` and `prev_log_term`.
    pub success: bool,
    /// Follower's highest replicated index after applying this RPC.
    pub match_index: u64,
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

#[derive(Debug)]
struct RaftState {
    current_term: u64,
    voted_for: Option<NodeId>,
    role: RaftRole,
    leader_id: Option<NodeId>,
    log: Vec<Arc<RaftEntry>>,
    /// Index and term of the entry just before `log[0]`: `(0, 0)` while nothing was dropped.
    base: u64,
    base_term: u64,
    /// What the dropped entries contributed to the dedup table and the partition cursors.
    prefix: compact::Prefix,
    commit_index: u64,
    last_applied: u64,
    /// Last log index when this node won its election. A leader serves only once it applied it.
    barrier: u64,
    /// Highest index written to the consensus journal.
    durable_index: u64,
    /// Bumped on every truncation so a stale leader flush cannot move `durable_index`.
    log_epoch: u64,
    next_index: HashMap<NodeId, u64>,
    match_index: HashMap<NodeId, u64>,
    /// Peers with a replication task in flight, keyed to the term that started it.
    busy: HashMap<NodeId, u64>,
    /// Peers whose most recent RPC succeeded.
    reachable: HashSet<NodeId>,
    /// Receipt of each applied append and whether it repeated an earlier one.
    applied_receipts: HashMap<u64, Applied>,
    /// Receipt and digest of the first stored append per `(stream, key)`.
    dedup: HashMap<(StreamId, String), (AppendReceipt, String)>,
    /// Peers that rejected the last RPC and receive empty probes until one succeeds.
    probing: HashSet<NodeId>,
    last_heard: Instant,
}

impl RaftState {
    fn last_log_index(&self) -> u64 {
        self.log.last().map_or(self.base, |e| e.index)
    }

    fn last_log_term(&self) -> u64 {
        self.log.last().map_or(self.base_term, |e| e.term)
    }

    /// Position in `log` of the entry with `index`, or `None` below the base or above the end.
    fn pos(&self, index: u64) -> Option<usize> {
        usize::try_from(index.checked_sub(self.base)?.checked_sub(1)?).ok()
    }

    /// Number of entries from `index` (inclusive) to skip when iterating `log` from that entry.
    fn skip_to(&self, index: u64) -> usize {
        usize::try_from(index.saturating_sub(self.base + 1)).unwrap_or(usize::MAX)
    }

    fn term_at(&self, index: u64) -> Option<u64> {
        if index == self.base {
            return Some(self.base_term);
        }
        self.log.get(self.pos(index)?).map(|e| e.term)
    }
}

/// Single Raft consensus node managing replication onto its local [`EmbeddedLogStore`].
///
/// A proposal is acknowledged once a majority holds it in the consensus journal.
/// The leader writes its own journal while the entry travels to the followers and
/// counts itself only after that write completes. Followers learn the new commit
/// index from the next `AppendEntries` and apply asynchronously.
#[derive(Debug)]
pub struct RaftNode {
    node_id: NodeId,
    peers: Vec<NodeId>,
    store: Arc<EmbeddedLogStore>,
    transport: Arc<dyn RaftTransport>,
    state: Mutex<RaftState>,
    journal: Option<Arc<redb::Database>>,
    /// Orders every journal write. Taken while the state lock is still held.
    journal_lock: Arc<Mutex<()>>,
    /// Serializes leader flushes so concurrent proposals share one journal commit.
    flush_lock: Mutex<()>,
    faulted: AtomicBool,
    resigned: AtomicBool,
    current_term_atomic: AtomicU64,
    leader_atomic: AtomicU64,
    is_leader_atomic: AtomicBool,
    serving_atomic: AtomicBool,
    progress: watch::Sender<u64>,
    hook: Option<Arc<dyn ApplyHook>>,
    timing: RaftTiming,
}

fn fault() -> LogError {
    LogError::Raft("consensus storage fault".to_owned())
}

impl RaftNode {
    /// Creates a new Raft node in `Follower` role backed by `store`.
    #[must_use]
    pub fn new(
        node_id: NodeId,
        peers: Vec<NodeId>,
        store: Arc<EmbeddedLogStore>,
        transport: Arc<dyn RaftTransport>,
    ) -> Self {
        let mut sorted_peers: Vec<NodeId> = peers.into_iter().filter(|&p| p != node_id).collect();
        sorted_peers.sort_unstable();
        sorted_peers.dedup();

        Self {
            node_id,
            peers: sorted_peers,
            store,
            transport,
            state: Mutex::new(RaftState {
                current_term: 0,
                voted_for: None,
                role: RaftRole::Follower,
                leader_id: None,
                log: Vec::new(),
                base: 0,
                base_term: 0,
                prefix: compact::Prefix::default(),
                commit_index: 0,
                last_applied: 0,
                barrier: 0,
                durable_index: 0,
                log_epoch: 0,
                next_index: HashMap::new(),
                match_index: HashMap::new(),
                busy: HashMap::new(),
                reachable: HashSet::new(),
                applied_receipts: HashMap::new(),
                dedup: HashMap::new(),
                probing: HashSet::new(),
                last_heard: Instant::now(),
            }),
            journal: None,
            journal_lock: Arc::default(),
            flush_lock: Mutex::default(),
            faulted: false.into(),
            resigned: false.into(),
            current_term_atomic: AtomicU64::new(0),
            leader_atomic: AtomicU64::new(0),
            is_leader_atomic: false.into(),
            serving_atomic: false.into(),
            progress: watch::channel(0).0,
            hook: None,
            timing: RaftTiming::default(),
        }
    }

    /// Attaches the side-effect hook. Call before [`RaftNode::recover`].
    #[must_use]
    pub fn with_hook(mut self, hook: Arc<dyn ApplyHook>) -> Self {
        self.hook = Some(hook);
        self
    }

    /// Replaces the default timing and batching limits.
    #[must_use]
    pub const fn with_timing(mut self, timing: RaftTiming) -> Self {
        self.timing = timing;
        self
    }

    /// Returns this node's unique ID.
    #[must_use]
    pub const fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Returns the local replicated [`EmbeddedLogStore`].
    #[must_use]
    pub fn store(&self) -> &Arc<EmbeddedLogStore> {
        &self.store
    }

    /// Returns the current Raft term (lock-free).
    #[must_use]
    pub fn current_term(&self) -> u64 {
        self.current_term_atomic.load(Ordering::Relaxed)
    }

    /// Returns whether this node currently believes it is the leader (lock-free).
    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.is_leader_atomic.load(Ordering::Acquire)
    }

    /// Whether this node is leader and has applied everything committed before its term began.
    ///
    /// A new leader holds acknowledged entries it has not applied yet. Serving requests before
    /// then would answer from a state that misses them (an unknown stream, a repeated receipt).
    #[must_use]
    pub fn is_serving(&self) -> bool {
        self.serving_atomic.load(Ordering::Acquire)
    }

    /// Returns the last known leader, if any (lock-free).
    #[must_use]
    pub fn leader_hint(&self) -> Option<NodeId> {
        match self.leader_atomic.load(Ordering::Acquire) {
            0 => None,
            id => Some(id),
        }
    }

    const fn quorum_size(&self) -> usize {
        let total = self.peers.len() + 1;
        (total / 2) + 1
    }

    fn publish_role(&self, st: &RaftState) {
        self.current_term_atomic
            .store(st.current_term, Ordering::Relaxed);
        self.leader_atomic
            .store(st.leader_id.unwrap_or(0), Ordering::Release);
        self.is_leader_atomic
            .store(st.role == RaftRole::Leader, Ordering::Release);
        self.serving_atomic.store(
            st.role == RaftRole::Leader && st.last_applied >= st.barrier,
            Ordering::Release,
        );
    }

    fn bump(&self) {
        self.progress.send_modify(|v| *v = v.wrapping_add(1));
    }

    fn step_down(&self, st: &mut RaftState, term: u64) {
        st.current_term = term;
        st.role = RaftRole::Follower;
        st.voted_for = None;
        st.leader_id = None;
        self.publish_role(st);
    }

    fn not_leader(st: &RaftState) -> LogError {
        LogError::NotLeader {
            leader_id: st.leader_id,
        }
    }

    /// Returns a snapshot of this node's Raft state.
    pub async fn status(&self) -> ClusterStatus {
        let st = self.state.lock().await;
        ClusterStatus {
            node_id: self.node_id,
            role: st.role,
            current_term: st.current_term,
            leader_id: st.leader_id,
            commit_index: st.commit_index,
            last_applied: st.last_applied,
            log_len: st.log.len(),
            log_base: st.base,
            durable_index: st.durable_index,
            match_index: if st.role == RaftRole::Leader {
                st.match_index.iter().map(|(k, v)| (*k, *v)).collect()
            } else {
                std::collections::BTreeMap::new()
            },
            peers: self.peers.clone(),
        }
    }

    /// Initiates a Raft leader election in `current_term + 1`.
    ///
    /// Votes are requested from every peer concurrently, so an unreachable peer
    /// costs at most one RPC timeout and never delays a reachable majority.
    /// Returns `true` if this node won quorum and became `Leader`.
    pub async fn start_election(self: &Arc<Self>) -> bool {
        if self.resigned.load(Ordering::Acquire) {
            return false;
        }
        let (term, last_idx, last_term) = {
            let mut st = self.state.lock().await;
            st.current_term += 1;
            st.role = RaftRole::Candidate;
            st.voted_for = Some(self.node_id);
            st.leader_id = None;
            st.last_heard = Instant::now();
            self.publish_role(&st);
            if self.persist(&mut st, None).await.is_err() {
                return false;
            }
            (st.current_term, st.last_log_index(), st.last_log_term())
        };

        let needed = self.quorum_size();
        let mut votes = 1usize; // self vote
        let mut ballots = tokio::task::JoinSet::new();
        for &peer in &self.peers {
            let transport = Arc::clone(&self.transport);
            let deadline = self.timing.rpc_timeout;
            let req = RequestVoteRequest {
                term,
                candidate_id: self.node_id,
                last_log_index: last_idx,
                last_log_term: last_term,
            };
            ballots.spawn(async move {
                tokio::time::timeout(deadline, transport.request_vote(peer, req)).await
            });
        }
        while votes < needed {
            let Some(ballot) = ballots.join_next().await else {
                break;
            };
            let Ok(Ok(Ok(resp))) = ballot else {
                continue;
            };
            if resp.term > term {
                let mut st = self.state.lock().await;
                if resp.term > st.current_term {
                    self.step_down(&mut st, resp.term);
                    self.persist(&mut st, None).await.ok();
                }
                return false;
            }
            if resp.vote_granted {
                votes += 1;
            }
        }
        drop(ballots);

        if votes < needed {
            return false;
        }
        let mut st = self.state.lock().await;
        if st.current_term != term || st.role != RaftRole::Candidate {
            return false;
        }
        st.role = RaftRole::Leader;
        st.leader_id = Some(self.node_id);
        let next = st.last_log_index() + 1;
        for &peer in &self.peers {
            st.next_index.insert(peer, next);
            st.match_index.insert(peer, 0);
        }
        st.reachable.clear();
        st.probing.clear();
        // Entries of earlier terms commit only behind an entry of this term. Without one,
        // acknowledged records could stay unapplied here until the next publication.
        let noop = (st.last_log_index() > st.commit_index).then(|| {
            let index = st.last_log_index() + 1;
            st.log.push(Arc::new(RaftEntry {
                index,
                term,
                command: RaftCommand::Control {
                    kind: "raft.noop".to_owned(),
                    body: String::new(),
                },
            }));
            index
        });
        st.barrier = st.last_log_index();
        self.publish_role(&st);
        self.kick_locked(&mut st);
        if let Some(index) = noop {
            if self.journal.is_none() {
                st.durable_index = index;
                self.advance_commit(&mut st).await.ok();
            } else {
                let node = Arc::clone(self);
                tokio::spawn(async move {
                    let _ = node.flush_leader(index).await;
                });
            }
        }
        true
    }

    /// Stops this node from leading or standing for election.
    ///
    /// Call it when the process begins to shut down, so a draining member does not keep
    /// the cluster waiting on a leader that no longer serves requests.
    pub async fn resign(&self) {
        self.resigned.store(true, Ordering::Release);
        let mut st = self.state.lock().await;
        if st.role == RaftRole::Leader {
            let term = st.current_term;
            self.step_down(&mut st, term);
        }
    }

    /// Handles an incoming `RequestVote` RPC from a candidate peer.
    pub async fn handle_request_vote(&self, req: RequestVoteRequest) -> RequestVoteResponse {
        let mut st = self.state.lock().await;

        if req.term < st.current_term {
            return RequestVoteResponse {
                term: st.current_term,
                vote_granted: false,
            };
        }

        if req.term > st.current_term {
            self.step_down(&mut st, req.term);
        }

        let my_last_term = st.last_log_term();
        let my_last_idx = st.last_log_index();
        let log_up_to_date = req.last_log_term > my_last_term
            || (req.last_log_term == my_last_term && req.last_log_index >= my_last_idx);

        let can_vote = st.voted_for.is_none() || st.voted_for == Some(req.candidate_id);
        let grant = can_vote && log_up_to_date;
        if grant {
            st.voted_for = Some(req.candidate_id);
            st.last_heard = Instant::now();
        }
        let durable = self.persist(&mut st, None).await.is_ok();
        RequestVoteResponse {
            term: st.current_term,
            vote_granted: durable && grant,
        }
    }

    /// Handles an incoming `AppendEntries` RPC from the cluster leader.
    ///
    /// New entries and the commit index are written to the journal in a single
    /// transaction before the reply, so an acknowledged entry survives a restart.
    pub async fn handle_append_entries(&self, req: AppendEntriesRequest) -> AppendEntriesResponse {
        let mut st = self.state.lock().await;

        if req.term < st.current_term {
            return AppendEntriesResponse {
                term: st.current_term,
                success: false,
                match_index: st.last_log_index(),
            };
        }

        let reject = AppendEntriesResponse {
            term: req.term,
            success: false,
            match_index: st.last_log_index(),
        };
        if req.term > st.current_term {
            self.step_down(&mut st, req.term);
            if self.persist(&mut st, None).await.is_err() {
                return reject;
            }
        }
        st.role = RaftRole::Follower;
        st.leader_id = Some(req.leader_id);
        st.last_heard = Instant::now();
        self.publish_role(&st);
        if self.faulted.load(Ordering::Acquire)
            || st.term_at(req.prev_log_index) != Some(req.prev_log_term)
        {
            return reject;
        }
        let mut matched = req.prev_log_index;
        let mut dirty = None;
        for entry in &req.entries {
            matched += 1;
            if entry.index != matched || entry.term > req.term {
                return reject;
            }
            if st.term_at(matched) != Some(entry.term) {
                if matched <= st.commit_index {
                    return reject;
                }
                dirty.get_or_insert(matched);
            }
        }
        if let Some(first) = dirty {
            let keep = st.skip_to(first);
            if keep < st.log.len() {
                st.log_epoch += 1;
                st.durable_index = st.durable_index.min(first - 1);
            }
            st.log.truncate(keep);
            st.log
                .extend(req.entries.into_iter().filter(|e| e.index >= first));
        }
        let commit = req.leader_commit.min(matched);
        if dirty.is_some() || commit > st.commit_index || st.durable_index < matched {
            st.commit_index = st.commit_index.max(commit);
            if self.persist(&mut st, dirty).await.is_err() {
                return reject;
            }
        }
        if self.apply_entries(&mut st).await.is_err() {
            return reject;
        }
        self.auto_compact(&mut st, req.safe_index).await;
        AppendEntriesResponse {
            term: req.term,
            success: true,
            match_index: matched,
        }
    }

    /// Proposes a durable append batch through Raft quorum consensus.
    ///
    /// # Errors
    /// Returns [`LogError::NotLeader`] if this node is not leader, or [`LogError::NoQuorum`]
    /// if a majority of peers cannot be reached.
    pub async fn propose_append(
        self: &Arc<Self>,
        stream: StreamId,
        partition: u32,
        fsync: FsyncPolicy,
        batch: Vec<LogRecord>,
    ) -> LogResult<AppendReceipt> {
        self.propose_append_with(stream, partition, fsync, batch, None)
            .await
    }

    /// Proposes an append batch carrying an opaque `context` for the [`ApplyHook`].
    ///
    /// # Errors
    /// Same failures as [`RaftNode::propose_append`].
    pub async fn propose_append_with(
        self: &Arc<Self>,
        stream: StreamId,
        partition: u32,
        fsync: FsyncPolicy,
        batch: Vec<LogRecord>,
        context: Option<String>,
    ) -> LogResult<AppendReceipt> {
        self.propose_append_outcome(stream, partition, fsync, batch, context, None)
            .await
            .map(|(receipt, _)| receipt)
    }

    /// Like [`RaftNode::propose_append_with`], also telling whether the entry repeated
    /// an earlier append and was therefore not stored again.
    ///
    /// # Errors
    /// Same failures as [`RaftNode::propose_append`].
    pub async fn propose_append_outcome(
        self: &Arc<Self>,
        stream: StreamId,
        partition: u32,
        fsync: FsyncPolicy,
        batch: Vec<LogRecord>,
        context: Option<String>,
        dedup: Option<DedupKey>,
    ) -> LogResult<(AppendReceipt, bool)> {
        let records: Vec<ReplicatedRecord> = batch.iter().map(ReplicatedRecord::from).collect();
        let (index, term, receipt) = self
            .propose(RaftCommand::AppendBatch {
                stream,
                partition,
                fsync,
                records,
                context,
                dedup,
            })
            .await?;
        let (receipt, repeated) = match receipt {
            Some(Applied::Stored(receipt)) => (receipt, false),
            Some(Applied::Repeated(receipt)) => (receipt, true),
            Some(Applied::Conflict { expected, actual }) => {
                return Err(LogError::IdempotencyConflict { expected, actual });
            }
            None => {
                return Err(LogError::Raft(format!(
                    "entry {index} missing applied receipt"
                )));
            }
        };
        Ok((
            AppendReceipt {
                raft_term: term,
                ..receipt
            },
            repeated,
        ))
    }

    /// Proposes a control command interpreted by the [`ApplyHook`] on every node.
    ///
    /// # Errors
    /// Same failures as [`RaftNode::propose_append`].
    pub async fn propose_control(self: &Arc<Self>, kind: String, body: String) -> LogResult<u64> {
        let (index, _, _) = self.propose(RaftCommand::Control { kind, body }).await?;
        Ok(index)
    }

    async fn propose(
        self: &Arc<Self>,
        command: RaftCommand,
    ) -> LogResult<(u64, u64, Option<Applied>)> {
        let mut progress = self.progress.subscribe();
        let (index, term) = {
            let mut st = self.state.lock().await;
            if st.role != RaftRole::Leader {
                return Err(Self::not_leader(&st));
            }
            if self.faulted.load(Ordering::Acquire) {
                return Err(fault());
            }
            let index = st.last_log_index() + 1;
            let term = st.current_term;
            st.log.push(Arc::new(RaftEntry {
                index,
                term,
                command,
            }));
            // Followers receive the entry while the leader journal write is still pending.
            self.kick_locked(&mut st);
            if self.journal.is_none() {
                st.durable_index = index;
                self.advance_commit(&mut st).await?;
            }
            (index, term)
        };
        self.flush_leader(index).await?;

        let deadline = tokio::time::Instant::now() + self.timing.commit_timeout;
        let mut retried = false;
        loop {
            {
                let mut st = self.state.lock().await;
                if st.term_at(index) != Some(term) {
                    return Err(Self::not_leader(&st));
                }
                if st.last_applied >= index {
                    return Ok((index, term, st.applied_receipts.remove(&index)));
                }
                if self.faulted.load(Ordering::Acquire) {
                    return Err(fault());
                }
                if st.role != RaftRole::Leader || st.current_term != term {
                    return Err(Self::not_leader(&st));
                }
                let in_flight = self.peers.iter().any(|p| st.busy.get(p) == Some(&term));
                if !in_flight {
                    if retried {
                        return Err(self.no_quorum(&st, index));
                    }
                    retried = true;
                    self.kick_locked(&mut st);
                }
            }
            if !matches!(
                tokio::time::timeout_at(deadline, progress.changed()).await,
                Ok(Ok(()))
            ) {
                let st = self.state.lock().await;
                return Err(self.no_quorum(&st, index));
            }
        }
    }

    fn no_quorum(&self, st: &RaftState, index: u64) -> LogError {
        let acks = usize::from(st.durable_index >= index)
            + self
                .peers
                .iter()
                .filter(|p| st.match_index.get(p).copied().unwrap_or(0) >= index)
                .count();
        LogError::NoQuorum {
            acks,
            needed: self.quorum_size(),
        }
    }

    /// Sends one replication round to every peer and waits for all of them to settle.
    ///
    /// Returns the number of nodes, including this leader, whose latest RPC succeeded.
    ///
    /// # Errors
    /// Returns [`LogError::NotLeader`] if this node is not leader.
    pub async fn heartbeat(self: &Arc<Self>) -> LogResult<usize> {
        let mut progress = self.progress.subscribe();
        let term = {
            let mut st = self.state.lock().await;
            if st.role != RaftRole::Leader {
                return Err(Self::not_leader(&st));
            }
            st.reachable.clear();
            self.kick_locked(&mut st);
            st.current_term
        };
        let deadline = tokio::time::Instant::now() + self.timing.rpc_timeout * 2;
        loop {
            {
                let st = self.state.lock().await;
                if st.role != RaftRole::Leader || st.current_term != term {
                    return Err(Self::not_leader(&st));
                }
                if !self.peers.iter().any(|p| st.busy.get(p) == Some(&term)) {
                    return Ok(1 + st.reachable.len());
                }
            }
            if !matches!(
                tokio::time::timeout_at(deadline, progress.changed()).await,
                Ok(Ok(()))
            ) {
                return Ok(1 + self.state.lock().await.reachable.len());
            }
        }
    }

    /// Starts the background driver that sends heartbeats while leader and
    /// calls an election after a randomized timeout without a leader.
    pub fn spawn_driver(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let weak = Arc::downgrade(self);
        let timing = self.timing;
        let id = self.node_id;
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(timing.heartbeat);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut timeout = election_timeout(id, timing.election_min);
            loop {
                tick.tick().await;
                let Some(node) = weak.upgrade() else {
                    break;
                };
                if node.resigned.load(Ordering::Acquire) {
                    break;
                }
                let silent = {
                    let mut st = node.state.lock().await;
                    if st.role == RaftRole::Leader {
                        if node.faulted.load(Ordering::Acquire) {
                            // A leader that cannot write must not keep followers from electing one that can.
                            let term = st.current_term;
                            node.step_down(&mut st, term);
                        } else {
                            node.kick_locked(&mut st);
                        }
                        None
                    } else {
                        Some(st.last_heard.elapsed())
                    }
                };
                if silent.is_some_and(|elapsed| elapsed >= timeout) {
                    timeout = election_timeout(id, timing.election_min);
                    node.start_election().await;
                }
            }
        })
    }

    /// Starts a replication task for every peer that has none in this term.
    fn kick_locked(self: &Arc<Self>, st: &mut RaftState) {
        if st.role != RaftRole::Leader || self.faulted.load(Ordering::Acquire) {
            return;
        }
        let term = st.current_term;
        for &peer in &self.peers {
            if st.busy.get(&peer) != Some(&term) {
                st.busy.insert(peer, term);
                let node = Arc::clone(self);
                tokio::spawn(async move { node.sync_peer(peer, term).await });
            }
        }
    }

    fn release_peer(&self, st: &mut RaftState, peer: NodeId, term: u64) {
        if st.busy.get(&peer) == Some(&term) {
            st.busy.remove(&peer);
        }
        self.bump();
    }

    /// Replicates to one peer until it holds the whole log and the current commit index.
    ///
    /// Entries proposed while an RPC is in flight are carried by the next RPC of the
    /// same task, so a busy follower receives them as one batch.
    async fn sync_peer(self: Arc<Self>, peer: NodeId, term: u64) {
        let mut rejects = 0u32;
        loop {
            let (req, sent_commit) = {
                let mut st = self.state.lock().await;
                if st.role != RaftRole::Leader || st.current_term != term {
                    self.release_peer(&mut st, peer, term);
                    return;
                }
                if self.faulted.load(Ordering::Acquire) {
                    self.release_peer(&mut st, peer, term);
                    return;
                }
                let next = st.next_index.get(&peer).copied().unwrap_or(1).max(1);
                let prev = next - 1;
                if prev < st.base {
                    // The entries this peer needs were dropped. Without snapshot transfer it
                    // stays behind; say so instead of retrying forever.
                    tracing::warn!(peer, next, base = st.base, "peer is behind the log base");
                    self.release_peer(&mut st, peer, term);
                    return;
                }
                let probe = st.probing.contains(&peer);
                let mut entries = Vec::new();
                let mut bytes = 0usize;
                for entry in
                    st.log
                        .iter()
                        .skip(st.skip_to(next))
                        .take(if probe { 0 } else { usize::MAX })
                {
                    if entries.len() >= self.timing.max_batch_entries
                        || (bytes >= self.timing.max_batch_bytes && !entries.is_empty())
                    {
                        break;
                    }
                    bytes += entry.command.approx_bytes();
                    entries.push(Arc::clone(entry));
                }
                let req = AppendEntriesRequest {
                    term,
                    leader_id: self.node_id,
                    prev_log_index: prev,
                    prev_log_term: st.term_at(prev).unwrap_or(0),
                    entries,
                    leader_commit: st.commit_index,
                    safe_index: self.safe_index(&st),
                };
                (req, st.commit_index)
            };

            let outcome = tokio::time::timeout(
                self.timing.rpc_timeout,
                self.transport.append_entries(peer, req),
            )
            .await;

            let mut st = self.state.lock().await;
            let Ok(Ok(resp)) = outcome else {
                st.reachable.remove(&peer);
                self.release_peer(&mut st, peer, term);
                return;
            };
            if resp.term > st.current_term {
                self.step_down(&mut st, resp.term);
                self.persist(&mut st, None).await.ok();
            }
            if st.role != RaftRole::Leader || st.current_term != term {
                self.release_peer(&mut st, peer, term);
                return;
            }
            if resp.success {
                st.reachable.insert(peer);
                st.probing.remove(&peer);
                let known = st.match_index.entry(peer).or_insert(0);
                *known = (*known).max(resp.match_index);
                st.next_index.insert(peer, resp.match_index + 1);
                let healthy = self.advance_commit(&mut st).await.is_ok();
                let caught_up =
                    resp.match_index >= st.last_log_index() && sent_commit == st.commit_index;
                if !healthy || caught_up {
                    self.release_peer(&mut st, peer, term);
                    return;
                }
            } else {
                rejects += 1;
                // Walk back with empty probes and never below what the peer already acknowledged.
                st.probing.insert(peer);
                let floor = st.match_index.get(&peer).copied().unwrap_or(0) + 1;
                let next = st.next_index.get(&peer).copied().unwrap_or(1);
                st.next_index.insert(
                    peer,
                    next.saturating_sub(1).min(resp.match_index + 1).max(floor),
                );
                if rejects > 8 {
                    st.reachable.remove(&peer);
                    self.release_peer(&mut st, peer, term);
                    return;
                }
            }
        }
    }

    /// Commits the highest index held durably by a majority and applies it.
    ///
    /// Only an entry of the current term commits by counting replicas.
    async fn advance_commit(&self, st: &mut RaftState) -> LogResult<()> {
        if st.role != RaftRole::Leader {
            return Ok(());
        }
        let mut held: Vec<u64> = self
            .peers
            .iter()
            .map(|p| st.match_index.get(p).copied().unwrap_or(0))
            .collect();
        held.push(st.durable_index.min(st.last_log_index()));
        held.sort_unstable_by(|a, b| b.cmp(a));
        let majority = held[self.quorum_size() - 1];
        if majority > st.commit_index && st.term_at(majority) == Some(st.current_term) {
            st.commit_index = majority;
        }
        let applied = self.apply_entries(st).await;
        if applied.is_ok() {
            let safe = self.safe_index(st);
            self.auto_compact(st, safe).await;
        }
        applied
    }

    /// Lowest index every other member has matched, or `u64::MAX` when there are no other
    /// members. Only a leader knows it; anything else reports `0`.
    fn safe_index(&self, st: &RaftState) -> u64 {
        if st.role != RaftRole::Leader {
            return 0;
        }
        self.peers
            .iter()
            .map(|p| st.match_index.get(p).copied().unwrap_or(0))
            .min()
            .unwrap_or(u64::MAX)
    }

    /// Drops old entries when `retain_entries` is set and at least that many can go at once,
    /// so each journal write removes a batch. Best effort: a failure leaves the log as it is.
    async fn auto_compact(&self, st: &mut RaftState, safe: u64) {
        let Some(retain) = self.timing.retain_entries else {
            return;
        };
        let target = safe.min(st.last_applied).saturating_sub(retain);
        if target.saturating_sub(st.base) >= retain.max(1) {
            let _ = self.compact_locked(st, target).await;
        }
    }

    async fn apply_entries(&self, st: &mut RaftState) -> LogResult<()> {
        let mut advanced = false;
        let mut result = Ok(());
        // An entry reaches the segments only after this node's journal holds it, so the
        // segments never run ahead of the journal that recovery reads.
        while st.last_applied < st.commit_index.min(st.durable_index) {
            if self.faulted.load(Ordering::Acquire) {
                result = Err(fault());
                break;
            }
            let Some(entry) = st
                .pos(st.last_applied + 1)
                .and_then(|pos| st.log.get(pos))
                .cloned()
            else {
                break;
            };
            match self.apply_one(st, &entry).await {
                Ok(outcome) => {
                    st.last_applied = entry.index;
                    if let Some(outcome) = outcome {
                        st.applied_receipts.insert(entry.index, outcome);
                    }
                    advanced = true;
                }
                Err(e) => {
                    result = Err(e);
                    break;
                }
            }
        }
        // Receipts are normally taken by the proposer. Drop the ones nobody claimed.
        if st.applied_receipts.len() > 16_384 {
            let floor = st.last_applied.saturating_sub(8_192);
            st.applied_receipts.retain(|index, _| *index > floor);
        }
        if advanced {
            // A new leader starts serving once it applied what was committed before its term.
            self.publish_role(st);
        }
        if advanced || result.is_err() {
            self.bump();
        }
        result
    }

    /// Applies one committed entry. A failure leaves the node faulted until restart,
    /// where recovery completes the append and replays the hook.
    async fn apply_one(&self, st: &mut RaftState, entry: &RaftEntry) -> LogResult<Option<Applied>> {
        self.faulted.store(true, Ordering::Release);
        let outcome = match &entry.command {
            RaftCommand::AppendBatch {
                stream,
                partition,
                fsync,
                records,
                dedup,
                ..
            } => {
                let known = dedup.as_ref().and_then(|d| {
                    st.dedup
                        .get(&(stream.clone(), d.key.clone()))
                        .map(|(receipt, digest)| (*receipt, digest.clone(), d))
                });
                if let Some((earlier, digest, d)) = known {
                    if digest == d.digest {
                        Applied::Repeated(earlier)
                    } else {
                        Applied::Conflict {
                            expected: digest,
                            actual: d.digest.clone(),
                        }
                    }
                } else {
                    let batch = records.iter().map(LogRecord::from).collect();
                    let receipt = self
                        .store
                        .append(stream, *partition, self.apply_policy(*fsync), batch)
                        .await?;
                    if let Some(d) = dedup {
                        st.dedup
                            .insert((stream.clone(), d.key.clone()), (receipt, d.digest.clone()));
                    }
                    Applied::Stored(receipt)
                }
            }
            RaftCommand::Control { .. } => {
                if let Some(hook) = &self.hook {
                    hook.applied(entry.index, &entry.command, None).await?;
                }
                self.faulted.store(false, Ordering::Release);
                return Ok(None);
            }
        };
        if let Some(hook) = &self.hook {
            let stored = match &outcome {
                Applied::Stored(receipt) => Some(receipt),
                _ => None,
            };
            hook.applied(entry.index, &entry.command, stored).await?;
        }
        self.faulted.store(false, Ordering::Release);
        Ok(Some(outcome))
    }

    /// With a journal the committed entry is already durable on a majority, so the
    /// segment write does not need its own synchronous flush. Recovery completes a
    /// segment that lost its tail.
    const fn apply_policy(&self, requested: FsyncPolicy) -> FsyncPolicy {
        match (self.journal.is_some(), requested) {
            (true, FsyncPolicy::Always) => FsyncPolicy::Interval { interval_ms: 10 },
            (_, other) => other,
        }
    }
}

fn election_timeout(node_id: NodeId, min: Duration) -> Duration {
    use std::hash::{BuildHasher, Hasher};
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(node_id);
    let span = u64::try_from(min.as_millis()).unwrap_or(u64::MAX).max(1);
    min + Duration::from_millis(hasher.finish() % span)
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

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod base_tests {
    use super::*;

    fn entry(index: u64, term: u64) -> Arc<RaftEntry> {
        Arc::new(RaftEntry {
            index,
            term,
            command: RaftCommand::Control {
                kind: "raft.noop".to_owned(),
                body: String::new(),
            },
        })
    }

    async fn node_with(base: u64, base_term: u64, entries: &[(u64, u64)]) -> RaftNode {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(EmbeddedLogStore::open(dir.path()).unwrap());
        let node = RaftNode::new(1, vec![2], store, Arc::new(SingleNodeTransport));
        {
            let mut st = node.state.lock().await;
            st.base = base;
            st.base_term = base_term;
            st.log = entries.iter().map(|(i, t)| entry(*i, *t)).collect();
        }
        node
    }

    #[tokio::test]
    async fn addressing_without_a_base_matches_the_one_based_log() {
        let node = node_with(0, 0, &[(1, 1), (2, 1), (3, 2)]).await;
        let st = node.state.lock().await;
        assert_eq!((st.last_log_index(), st.last_log_term()), (3, 2));
        assert_eq!(st.term_at(0), Some(0));
        assert_eq!(st.term_at(2), Some(1));
        assert_eq!(st.term_at(4), None);
        assert_eq!(st.pos(1), Some(0));
        assert_eq!(st.skip_to(1), 0);
        assert_eq!(st.skip_to(3), 2);
    }

    #[tokio::test]
    async fn addressing_above_a_base_skips_the_dropped_prefix() {
        // Entries 1..=100 were dropped; the log holds 101..=103.
        let node = node_with(100, 7, &[(101, 7), (102, 8), (103, 8)]).await;
        let st = node.state.lock().await;
        assert_eq!((st.last_log_index(), st.last_log_term()), (103, 8));
        assert_eq!(st.term_at(100), Some(7), "the base keeps its term");
        assert_eq!(st.term_at(99), None, "below the base is unknown");
        assert_eq!(st.term_at(0), None);
        assert_eq!(st.term_at(102), Some(8));
        assert_eq!(st.pos(101), Some(0));
        assert_eq!(st.pos(100), None);
        assert_eq!(st.skip_to(101), 0);
        assert_eq!(st.skip_to(103), 2);
    }

    #[tokio::test]
    async fn an_emptied_log_reports_its_base() {
        let node = node_with(100, 7, &[]).await;
        let st = node.state.lock().await;
        assert_eq!((st.last_log_index(), st.last_log_term()), (100, 7));
        assert_eq!(st.term_at(100), Some(7));
    }
}
