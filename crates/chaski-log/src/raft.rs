//! Pure-Rust Raft Consensus engine, replicated [`RaftLogStore`], and [`RaftSequencer`].
//!
//! Plugs directly into Chaski's [`LogStore`] and [`Sequencer`] traits so multi-node Raft
//! replication is additive without rewriting upper broker layers.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock};
use tokio::task::JoinSet;

use crate::embedded::EmbeddedLogStore;
use crate::error::{LogError, LogResult};
use crate::store::{LogStore, Sequencer};
use crate::types::{
    AppendReceipt, CompactionStats, FsyncPolicy, LogRecord, PartitionStats, StoredRecord,
    StreamConfig, StreamId,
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
    pub key: Vec<u8>,
    /// Encoded envelope headers.
    pub headers: Vec<u8>,
    /// Opaque payload bytes.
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

/// Replicated command applied deterministically to every node's [`EmbeddedLogStore`]
/// and upper broker metadata.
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
    },
    /// Replicate stream creation metadata so followers can serve reads & consumers immediately.
    CreateStream {
        /// Stream configuration.
        config: StreamConfig,
        /// Creation timestamp in nanoseconds.
        created_at_ns: i64,
    },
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
    pub entries: Vec<RaftEntry>,
    /// Leader's `commit_index`.
    pub leader_commit: u64,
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
    /// Total entries in the Raft log.
    pub log_len: usize,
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
    log: Vec<RaftEntry>,
    commit_index: u64,
    last_applied: u64,
    next_index: HashMap<NodeId, u64>,
    match_index: HashMap<NodeId, u64>,
    applied_receipts: HashMap<u64, AppendReceipt>,
}

impl RaftState {
    fn last_log_index(&self) -> u64 {
        self.log.last().map_or(0, |e| e.index)
    }

    fn last_log_term(&self) -> u64 {
        self.log.last().map_or(0, |e| e.term)
    }

    fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        let pos = usize::try_from(index.checked_sub(1)?).ok()?;
        self.log.get(pos).map(|e| e.term)
    }
}

type ApplyHook = Arc<dyn Fn(&RaftCommand) + Send + Sync>;

#[derive(Debug, Serialize, Deserialize)]
struct PersistedRaftState {
    current_term: u64,
    voted_for: Option<NodeId>,
    log: Vec<RaftEntry>,
    commit_index: u64,
    last_applied: u64,
}

/// Single Raft consensus node managing replication onto its local [`EmbeddedLogStore`].
pub struct RaftNode {
    node_id: NodeId,
    peers: Vec<NodeId>,
    store: Arc<EmbeddedLogStore>,
    transport: Arc<dyn RaftTransport>,
    state: Mutex<RaftState>,
    current_term_atomic: AtomicU64,
    state_path: Option<PathBuf>,
    on_apply: StdMutex<Option<ApplyHook>>,
}

impl std::fmt::Debug for RaftNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftNode")
            .field("node_id", &self.node_id)
            .field("peers", &self.peers)
            .field("state_path", &self.state_path)
            .finish_non_exhaustive()
    }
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
        Self::build(node_id, peers, store, transport, None)
    }

    /// Creates a Raft node that persists `(current_term, voted_for, log, commit_index, last_applied)`
    /// atomically to `state_path` and restores it on restart.
    #[must_use]
    pub fn new_persistent(
        node_id: NodeId,
        peers: Vec<NodeId>,
        store: Arc<EmbeddedLogStore>,
        transport: Arc<dyn RaftTransport>,
        state_path: PathBuf,
    ) -> Self {
        Self::build(node_id, peers, store, transport, Some(state_path))
    }

    fn build(
        node_id: NodeId,
        peers: Vec<NodeId>,
        store: Arc<EmbeddedLogStore>,
        transport: Arc<dyn RaftTransport>,
        state_path: Option<PathBuf>,
    ) -> Self {
        let mut sorted_peers: Vec<NodeId> = peers.into_iter().filter(|&p| p != node_id).collect();
        sorted_peers.sort_unstable();
        sorted_peers.dedup();

        let restored = state_path
            .as_ref()
            .and_then(|p| std::fs::read(p).ok())
            .and_then(|bytes| serde_json::from_slice::<PersistedRaftState>(&bytes).ok());

        let (current_term, voted_for, log, commit_index, last_applied) = restored.map_or_else(
            || (0, None, Vec::new(), 0, 0),
            |p| {
                (
                    p.current_term,
                    p.voted_for,
                    p.log,
                    p.commit_index,
                    p.last_applied,
                )
            },
        );

        Self {
            node_id,
            peers: sorted_peers,
            store,
            transport,
            state: Mutex::new(RaftState {
                current_term,
                voted_for,
                role: RaftRole::Follower,
                leader_id: None,
                log,
                commit_index,
                last_applied,
                next_index: HashMap::new(),
                match_index: HashMap::new(),
                applied_receipts: HashMap::new(),
            }),
            current_term_atomic: AtomicU64::new(current_term),
            state_path,
            on_apply: StdMutex::new(None),
        }
    }

    /// Registers a post-apply hook invoked on both leader and followers whenever a
    /// committed [`RaftCommand`] is applied locally.
    pub fn set_on_apply(&self, hook: ApplyHook) {
        let mut guard = self
            .on_apply
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(hook);
    }

    fn persist_state(&self, st: &RaftState) {
        let Some(path) = self.state_path.as_ref() else {
            return;
        };
        let snapshot = PersistedRaftState {
            current_term: st.current_term,
            voted_for: st.voted_for,
            log: st.log.clone(),
            commit_index: st.commit_index,
            last_applied: st.last_applied,
        };
        if let Ok(encoded) = serde_json::to_vec(&snapshot) {
            let tmp = path.with_extension("json.tmp");
            if let Some(parent) = path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if std::fs::write(&tmp, &encoded).is_ok() {
                let _ = std::fs::rename(&tmp, path);
            }
        }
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

    const fn quorum_size(&self) -> usize {
        let total = self.peers.len() + 1;
        (total / 2) + 1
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
            peers: self.peers.clone(),
        }
    }

    /// Initiates a Raft leader election in `current_term + 1`.
    /// Returns `true` if this node won quorum and became `Leader`.
    pub async fn start_election(&self) -> bool {
        let (term, last_idx, last_term) = {
            let mut st = self.state.lock().await;
            st.current_term += 1;
            st.role = RaftRole::Candidate;
            st.voted_for = Some(self.node_id);
            st.leader_id = None;
            self.current_term_atomic
                .store(st.current_term, Ordering::Relaxed);
            (st.current_term, st.last_log_index(), st.last_log_term())
        };

        let mut votes = 1usize; // self vote
        let needed = self.quorum_size();

        for &peer in &self.peers {
            let req = RequestVoteRequest {
                term,
                candidate_id: self.node_id,
                last_log_index: last_idx,
                last_log_term: last_term,
            };
            if let Ok(resp) = self.transport.request_vote(peer, req).await {
                if resp.term > term {
                    let mut st = self.state.lock().await;
                    if resp.term > st.current_term {
                        st.current_term = resp.term;
                        st.role = RaftRole::Follower;
                        st.voted_for = None;
                        st.leader_id = None;
                        self.current_term_atomic
                            .store(st.current_term, Ordering::Relaxed);
                    }
                    return false;
                }
                if resp.vote_granted {
                    votes += 1;
                }
            }
        }

        if votes >= needed {
            let mut st = self.state.lock().await;
            if st.current_term == term && st.role == RaftRole::Candidate {
                st.role = RaftRole::Leader;
                st.leader_id = Some(self.node_id);
                let next = st.last_log_index() + 1;
                for &peer in &self.peers {
                    st.next_index.insert(peer, next);
                    st.match_index.insert(peer, 0);
                }
                return true;
            }
        }

        false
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
            st.current_term = req.term;
            st.role = RaftRole::Follower;
            st.voted_for = None;
            st.leader_id = None;
            self.current_term_atomic
                .store(st.current_term, Ordering::Relaxed);
        }

        let my_last_term = st.last_log_term();
        let my_last_idx = st.last_log_index();
        let log_up_to_date = req.last_log_term > my_last_term
            || (req.last_log_term == my_last_term && req.last_log_index >= my_last_idx);

        let can_vote = st.voted_for.is_none() || st.voted_for == Some(req.candidate_id);
        if can_vote && log_up_to_date {
            st.voted_for = Some(req.candidate_id);
            RequestVoteResponse {
                term: st.current_term,
                vote_granted: true,
            }
        } else {
            RequestVoteResponse {
                term: st.current_term,
                vote_granted: false,
            }
        }
    }

    /// Handles an incoming `AppendEntries` RPC from the cluster leader.
    pub async fn handle_append_entries(&self, req: AppendEntriesRequest) -> AppendEntriesResponse {
        let mut st = self.state.lock().await;

        if req.term < st.current_term {
            return AppendEntriesResponse {
                term: st.current_term,
                success: false,
                match_index: st.last_log_index(),
            };
        }

        if req.term > st.current_term || st.role != RaftRole::Follower {
            st.current_term = req.term;
            st.role = RaftRole::Follower;
            st.voted_for = None;
            self.current_term_atomic
                .store(st.current_term, Ordering::Relaxed);
        }
        st.leader_id = Some(req.leader_id);

        // Log consistency check at `prev_log_index`.
        if st.term_at(req.prev_log_index) != Some(req.prev_log_term) {
            return AppendEntriesResponse {
                term: st.current_term,
                success: false,
                match_index: st.last_log_index(),
            };
        }

        // Append new entries (truncating any conflicting suffix).
        for entry in req.entries {
            let pos = usize::try_from(entry.index.saturating_sub(1)).unwrap_or(usize::MAX);
            if let Some(existing) = st.log.get(pos) {
                if existing.term != entry.term {
                    st.log.truncate(pos);
                    st.log.push(entry);
                }
            } else {
                st.log.push(entry);
            }
        }

        if req.leader_commit > st.commit_index {
            st.commit_index = req.leader_commit.min(st.last_log_index());
        }

        let to_apply = Self::collect_unapplied(&st);
        let match_index = st.last_log_index();
        let term = st.current_term;
        self.persist_state(&st);
        drop(st);

        self.apply_entries(to_apply).await;

        AppendEntriesResponse {
            term,
            success: true,
            match_index,
        }
    }

    /// Proposes a replicated stream creation through Raft quorum consensus.
    ///
    /// # Errors
    /// Returns [`LogError::NotLeader`] if this node is not leader, or [`LogError::NoQuorum`]
    /// if a majority of peers cannot be reached.
    pub async fn propose_create_stream(
        &self,
        config: StreamConfig,
        created_at_ns: i64,
    ) -> LogResult<()> {
        let (entry_index, term) = {
            let mut st = self.state.lock().await;
            if st.role != RaftRole::Leader {
                return Err(LogError::NotLeader {
                    leader_id: st.leader_id,
                });
            }
            let idx = st.last_log_index() + 1;
            let term = st.current_term;
            st.log.push(RaftEntry {
                index: idx,
                term,
                command: RaftCommand::CreateStream {
                    config,
                    created_at_ns,
                },
            });
            self.persist_state(&st);
            (idx, term)
        };

        let acks = self.replicate_to_peers(term).await?;
        let needed = self.quorum_size();
        if acks < needed {
            return Err(LogError::NoQuorum { acks, needed });
        }

        let to_apply = {
            let mut st = self.state.lock().await;
            if entry_index > st.commit_index {
                st.commit_index = entry_index;
            }
            self.persist_state(&st);
            Self::collect_unapplied(&st)
        };
        self.apply_entries(to_apply).await;

        // Propagate updated `leader_commit` so followers apply immediately too.
        let _ = self.replicate_to_peers(term).await;
        Ok(())
    }

    /// Proposes a durable append batch through Raft quorum consensus.
    ///
    /// # Errors
    /// Returns [`LogError::NotLeader`] if this node is not leader, or [`LogError::NoQuorum`]
    /// if a majority of peers cannot be reached.
    pub async fn propose_append(
        &self,
        stream: StreamId,
        partition: u32,
        fsync: FsyncPolicy,
        batch: Vec<LogRecord>,
    ) -> LogResult<AppendReceipt> {
        let (entry_index, term) = {
            let mut st = self.state.lock().await;
            if st.role != RaftRole::Leader {
                return Err(LogError::NotLeader {
                    leader_id: st.leader_id,
                });
            }
            let idx = st.last_log_index() + 1;
            let term = st.current_term;
            let records: Vec<ReplicatedRecord> = batch.iter().map(ReplicatedRecord::from).collect();
            st.log.push(RaftEntry {
                index: idx,
                term,
                command: RaftCommand::AppendBatch {
                    stream,
                    partition,
                    fsync,
                    records,
                },
            });
            (idx, term)
        };

        let acks = self.replicate_to_peers(term).await?;
        let needed = self.quorum_size();
        if acks < needed {
            return Err(LogError::NoQuorum { acks, needed });
        }

        // Advance commit index and apply locally.
        let to_apply = {
            let mut st = self.state.lock().await;
            if entry_index > st.commit_index {
                st.commit_index = entry_index;
            }
            self.persist_state(&st);
            Self::collect_unapplied(&st)
        };
        self.apply_entries(to_apply).await;

        // Propagate updated `leader_commit` so followers apply immediately too.
        let _ = self.replicate_to_peers(term).await;

        let st = self.state.lock().await;
        let receipt = st
            .applied_receipts
            .get(&entry_index)
            .copied()
            .ok_or_else(|| {
                LogError::Raft(format!("entry {entry_index} missing applied receipt"))
            })?;
        Ok(AppendReceipt {
            raft_term: term,
            ..receipt
        })
    }

    /// Sends a leader heartbeat / catch-up replication round to all peers.
    ///
    /// # Errors
    /// Returns [`LogError::NotLeader`] if this node is not leader.
    pub async fn heartbeat(&self) -> LogResult<usize> {
        let term = {
            let st = self.state.lock().await;
            if st.role != RaftRole::Leader {
                return Err(LogError::NotLeader {
                    leader_id: st.leader_id,
                });
            }
            st.current_term
        };
        self.replicate_to_peers(term).await
    }

    fn build_append_request(
        &self,
        st: &RaftState,
        peer: NodeId,
        expected_term: u64,
    ) -> LogResult<AppendEntriesRequest> {
        if st.role != RaftRole::Leader || st.current_term != expected_term {
            return Err(LogError::NotLeader {
                leader_id: st.leader_id,
            });
        }
        let next_idx = *st.next_index.get(&peer).unwrap_or(&1);
        let prev_idx = next_idx.saturating_sub(1);
        let prev_term = st.term_at(prev_idx).unwrap_or(0);
        let start_pos = usize::try_from(prev_idx).unwrap_or(0);
        let entries = if start_pos < st.log.len() {
            st.log[start_pos..].to_vec()
        } else {
            Vec::new()
        };
        Ok(AppendEntriesRequest {
            term: st.current_term,
            leader_id: self.node_id,
            prev_log_index: prev_idx,
            prev_log_term: prev_term,
            entries,
            leader_commit: st.commit_index,
        })
    }

    async fn step_down_for_term(&self, new_term: u64) {
        let mut st = self.state.lock().await;
        if new_term > st.current_term {
            st.current_term = new_term;
            st.role = RaftRole::Follower;
            st.voted_for = None;
            st.leader_id = None;
            self.current_term_atomic
                .store(st.current_term, Ordering::Relaxed);
            self.persist_state(&st);
        }
    }

    async fn replicate_to_peers(&self, expected_term: u64) -> LogResult<usize> {
        let mut acks = 1usize; // leader itself
        if self.peers.is_empty() {
            return Ok(acks);
        }

        // Dispatch AppendEntries to all peers in parallel so quorum latency tracks
        // the fastest majority rather than the slowest/unreachable peer.
        let mut join_set = JoinSet::new();
        for &peer in &self.peers {
            let req = {
                let st = self.state.lock().await;
                self.build_append_request(&st, peer, expected_term)?
            };
            let transport = Arc::clone(&self.transport);
            join_set.spawn(async move { (peer, transport.append_entries(peer, req).await) });
        }

        let mut retry_peers = Vec::new();
        while let Some(joined) = join_set.join_next().await {
            let Ok((peer, Ok(resp))) = joined else {
                continue;
            };
            if resp.term > expected_term {
                self.step_down_for_term(resp.term).await;
                return Err(LogError::NotLeader { leader_id: None });
            }
            if resp.success {
                let mut st = self.state.lock().await;
                st.match_index.insert(peer, resp.match_index);
                st.next_index.insert(peer, resp.match_index + 1);
                acks += 1;
            } else {
                let mut st = self.state.lock().await;
                let cur = *st.next_index.get(&peer).unwrap_or(&1);
                st.next_index.insert(peer, cur.saturating_sub(1).max(1));
                retry_peers.push(peer);
            }
        }

        // Backtrack lagging followers that rejected `prev_log_index`.
        for peer in retry_peers {
            for _attempt in 0..7 {
                let req = {
                    let st = self.state.lock().await;
                    self.build_append_request(&st, peer, expected_term)?
                };
                let Ok(resp) = self.transport.append_entries(peer, req).await else {
                    break;
                };
                if resp.term > expected_term {
                    self.step_down_for_term(resp.term).await;
                    return Err(LogError::NotLeader { leader_id: None });
                }
                if resp.success {
                    let mut st = self.state.lock().await;
                    st.match_index.insert(peer, resp.match_index);
                    st.next_index.insert(peer, resp.match_index + 1);
                    acks += 1;
                    break;
                }
                let mut st = self.state.lock().await;
                let cur = *st.next_index.get(&peer).unwrap_or(&1);
                st.next_index.insert(peer, cur.saturating_sub(1).max(1));
            }
        }

        Ok(acks)
    }

    fn collect_unapplied(st: &RaftState) -> Vec<RaftEntry> {
        let mut out = Vec::new();
        for idx in (st.last_applied + 1)..=st.commit_index {
            let pos = usize::try_from(idx.saturating_sub(1)).unwrap_or(usize::MAX);
            if let Some(entry) = st.log.get(pos) {
                out.push(entry.clone());
            }
        }
        out
    }

    async fn apply_entries(&self, entries: Vec<RaftEntry>) {
        let hook = self
            .on_apply
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();

        for entry in entries {
            match &entry.command {
                RaftCommand::AppendBatch {
                    stream,
                    partition,
                    fsync,
                    records,
                } => {
                    let batch: Vec<LogRecord> = records.iter().map(LogRecord::from).collect();
                    if let Ok(receipt) = self.store.append(stream, *partition, *fsync, batch).await
                    {
                        let mut st = self.state.lock().await;
                        if entry.index > st.last_applied {
                            st.last_applied = entry.index;
                        }
                        st.applied_receipts.insert(entry.index, receipt);
                        self.persist_state(&st);
                        drop(st);
                        if let Some(cb) = hook.as_ref() {
                            cb(&entry.command);
                        }
                    }
                }
                RaftCommand::CreateStream { .. } => {
                    if let Some(cb) = hook.as_ref() {
                        cb(&entry.command);
                    }
                    let mut st = self.state.lock().await;
                    if entry.index > st.last_applied {
                        st.last_applied = entry.index;
                    }
                    self.persist_state(&st);
                }
            }
        }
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
