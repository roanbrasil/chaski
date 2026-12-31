//! [`RaftNode`]: one openraft member with Chaski's journal, state machine and transport.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::time::{Duration, Instant};

use futures::StreamExt;
use openraft::async_runtime::WatchReceiver;
use openraft::errors::{ClientWriteError, Fatal, ForwardReason};
use openraft::raft::WriteOption;
use openraft::{Raft, RaftMetrics, ServerState, SnapshotPolicy};
use tokio::sync::OnceCell;

use super::journal::{CACHE_BYTES, Journal, LogStorage, err};
use super::machine::{Machine, Progress};
use super::network::{Links, MetricsReceiver, Network, Peer, matched};
use super::types::{Applied, Membership, Proposal, RESERVED, TypeConfig, Vote};
use super::{
    AppendEntriesRequest, AppendEntriesResponse, ApplyHook, ClusterStatus, DedupKey,
    MAX_ENTRY_BYTES, NodeId, RaftCommand, RaftRole, RaftTiming, RaftTransport, ReplicatedRecord,
    RequestVoteRequest, RequestVoteResponse,
};
use crate::embedded::EmbeddedLogStore;
use crate::error::{LogError, LogResult};
use crate::types::{AppendReceipt, FsyncPolicy, LogRecord, StreamId};

/// How often waiting loops look at the state again.
const POLL: Duration = Duration::from_millis(5);

pub(super) type Core = Raft<TypeConfig, Machine>;
type Metrics = RaftMetrics<TypeConfig>;

fn fault() -> LogError {
    LogError::Raft("consensus storage fault".to_owned())
}

/// Single Raft consensus node managing replication onto its local [`EmbeddedLogStore`].
///
/// A proposal is acknowledged once a majority holds it in the consensus journal and this node
/// applied it. The leader writes its own journal while the entry travels to the followers and
/// counts itself only after that write completes. Followers apply asynchronously.
///
/// The member list is fixed: every member starts from the same first log entry, which holds it.
#[derive(Debug)]
pub struct RaftNode {
    node_id: NodeId,
    pub(super) peers: Vec<NodeId>,
    store: Arc<EmbeddedLogStore>,
    transport: Arc<dyn RaftTransport>,
    hook: Option<Arc<dyn ApplyHook>>,
    timing: RaftTiming,
    journal: Arc<Journal>,
    progress: Arc<Progress>,
    links: OnceCell<Arc<Links>>,
    /// The recovered state machine, until the core takes it.
    machine: StdMutex<Option<Machine>>,
    core: OnceCell<CoreHandle>,
    resigned: AtomicBool,
    /// Whether a task is dropping old entries.
    compacting: Arc<AtomicBool>,
    /// Directory of the journal, once there is one.
    pub(super) root: Option<PathBuf>,
    /// Held while a snapshot is written.
    pub(super) exporting: Arc<tokio::sync::Mutex<()>>,
}

struct CoreHandle(Core);

impl std::fmt::Debug for CoreHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Core")
    }
}

/// Ends with the core, which holds the sender.
async fn count_leaders(mut metrics: MetricsReceiver, progress: Arc<Progress>) {
    let mut last = None;
    loop {
        let seen = {
            let m = metrics.borrow_watched();
            m.current_leader.map(|leader| (m.current_term, leader))
        };
        if seen.is_some() && seen != last {
            last = seen;
            progress.leaders.fetch_add(1, Ordering::Relaxed);
        }
        if metrics.changed().await.is_err() {
            return;
        }
    }
}

impl Drop for RaftNode {
    fn drop(&mut self) {
        // The core stops in the background. It must not write to the store any more, which the
        // owner may open again right away.
        self.progress.stopped.store(true, Ordering::Release);
    }
}

pub(super) fn membership(node_id: NodeId, peers: &[NodeId]) -> Membership {
    let members: BTreeSet<NodeId> = peers.iter().copied().chain([node_id]).collect();
    Membership::new_with_defaults(vec![members], [])
}

/// One event of [`RaftNode::propose_appends`].
#[derive(Debug, Clone)]
pub struct Append {
    /// Partition that stores it.
    pub partition: u32,
    /// The event.
    pub record: LogRecord,
    /// Opaque text for the [`ApplyHook`].
    pub context: Option<String>,
    /// Recognizes a repetition.
    pub dedup: DedupKey,
}

/// Index and term of a committed entry, and what applying it gave.
type Written = (u64, u64, Option<Applied>);

fn append_receipt((index, term, applied): Written) -> LogResult<(AppendReceipt, bool)> {
    let (receipt, repeated) = match applied {
        Some(Applied::Stored(receipt)) => (receipt, false),
        Some(Applied::Repeated(receipt)) => (receipt, true),
        Some(Applied::Conflict { expected, actual }) => {
            return Err(LogError::IdempotencyConflict { expected, actual });
        }
        Some(Applied::Moved { expected, next }) => {
            return Err(LogError::SequenceMoved { expected, next });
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
        let journal = Journal::in_memory(&membership(node_id, &sorted_peers));
        Self {
            node_id,
            peers: sorted_peers,
            store,
            transport,
            hook: None,
            timing: RaftTiming::default(),
            journal,
            progress: Arc::default(),
            links: OnceCell::new(),
            machine: StdMutex::default(),
            core: OnceCell::new(),
            resigned: false.into(),
            compacting: Arc::default(),
            root: None,
            exporting: Arc::default(),
        }
    }

    /// Attaches the side-effect hook. Call before [`RaftNode::recover`].
    #[must_use]
    pub fn with_hook(mut self, hook: Arc<dyn ApplyHook>) -> Self {
        self.hook = Some(hook);
        self
    }

    /// Replaces the default timing and batching limits. Call before [`RaftNode::recover`].
    #[must_use]
    pub const fn with_timing(mut self, timing: RaftTiming) -> Self {
        self.timing = timing;
        self
    }

    /// Attach durable consensus state before exposing this node to peers.
    ///
    /// The journal lives in `root/consensus.redb` and the applied data in `root/streams`.
    ///
    /// # Errors
    /// Rejects a different membership, a missing journal, the journal of an engine older than
    /// openraft, or conflicting applied data.
    pub async fn recover(self, root: &Path) -> LogResult<Self> {
        self.recover_at(&root.join("consensus.redb"), &root.join("streams"))
            .await
    }

    /// Attach durable consensus state kept in `journal`, for a store rooted at `streams`.
    ///
    /// # Errors
    /// Same failures as [`RaftNode::recover`].
    pub async fn recover_at(mut self, journal: &Path, streams: &Path) -> LogResult<Self> {
        let populated = streams.read_dir()?.next().transpose()?.is_some();
        let members = membership(self.node_id, &self.peers);
        let loaded = Journal::open(journal, self.node_id, &self.peers, &members, populated).await?;
        self.root = journal.parent().map(Path::to_owned);
        self.journal = Arc::clone(&loaded.journal);
        let mut machine = self.new_machine();
        machine.restore(loaded).await?;
        self.machine = StdMutex::new(Some(machine));
        self.core().await?;
        Ok(self)
    }

    fn new_machine(&self) -> Machine {
        Machine::new(
            Arc::clone(&self.store),
            Arc::clone(&self.journal),
            membership(self.node_id, &self.peers),
            self.hook.clone(),
            Arc::clone(&self.progress),
        )
    }

    async fn links(&self) -> &Arc<Links> {
        self.links
            .get_or_init(|| async {
                Arc::new(Links::new(
                    Arc::clone(&self.transport),
                    self.timing,
                    &self.peers,
                ))
            })
            .await
    }

    /// Upper bound of the election timeout, which is also the leader lease.
    fn lease(&self) -> Duration {
        self.timing.election_min * 2
    }

    fn config(&self) -> LogResult<Arc<openraft::Config>> {
        let ms = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX).max(1);
        let config = openraft::Config {
            cluster_name: "chaski".to_owned(),
            heartbeat_interval: ms(self.timing.heartbeat),
            election_timeout_min: ms(self.timing.election_min),
            election_timeout_max: ms(self.lease()),
            max_payload_entries: self.timing.max_batch_entries.max(1) as u64,
            // Entries go only through `compact_through`: a member that needs a dropped entry
            // cannot be brought back without snapshot transfer.
            snapshot_policy: SnapshotPolicy::Never,
            max_in_snapshot_log_to_keep: u64::MAX,
            // `spawn_driver` turns both on.
            enable_heartbeat: false,
            enable_elect: false,
            // A member that was cut off does not raise the term before it can win.
            enable_pre_vote: Some(true),
            enable_leader_restore: Some(false),
            ..openraft::Config::default()
        };
        Ok(Arc::new(config.validate().map_err(err)?))
    }

    /// The running consensus core, started on first use.
    pub(super) async fn core(&self) -> LogResult<&Core> {
        let handle = self
            .core
            .get_or_try_init(|| async {
                let recovered = self
                    .machine
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
                let machine = recovered.unwrap_or_else(|| self.new_machine());
                let log = LogStorage {
                    journal: Arc::clone(&self.journal),
                    max_batch_bytes: self.timing.max_batch_bytes,
                    cache_bytes: CACHE_BYTES,
                };
                let links = Arc::clone(self.links().await);
                let network = Network(Arc::clone(&links));
                let core = Raft::new(self.node_id, self.config()?, network, log, machine)
                    .await
                    .map_err(err)?;
                links.watch(core.metrics());
                tokio::spawn(count_leaders(core.metrics(), Arc::clone(&self.progress)));
                Ok::<_, LogError>(CoreHandle(core))
            })
            .await?;
        Ok(&handle.0)
    }

    /// Reads the core's metrics. `None` before the core runs.
    fn metrics<T>(&self, read: impl FnOnce(&Metrics) -> T) -> Option<T> {
        let rx = self.core.get()?.0.metrics();
        let metrics = rx.borrow_watched();
        Some(read(&metrics))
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

    /// Returns the current Raft term.
    #[must_use]
    pub fn current_term(&self) -> u64 {
        // The core publishes its metrics a moment after it starts; the stored vote is there at once.
        let stored = self.journal.vote().map_or(0, |v| v.leader_id().term);
        self.metrics(|m| m.current_term).unwrap_or(0).max(stored)
    }

    /// Whether this node cannot take part any more: storage failed or it is shutting down.
    #[must_use]
    pub fn is_faulted(&self) -> bool {
        self.progress.stopped.load(Ordering::Acquire)
            || self.metrics(|m| m.running_state.is_err()) == Some(true)
    }

    fn leading_term(&self) -> Option<u64> {
        if self.resigned.load(Ordering::Acquire) || self.progress.stopped.load(Ordering::Acquire) {
            return None;
        }
        self.metrics(|m| {
            (m.state == ServerState::Leader && m.running_state.is_ok()).then_some(m.current_term)
        })
        .flatten()
    }

    /// Returns whether this node currently believes it is the leader.
    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.leading_term().is_some()
    }

    /// Whether this node is leader and has applied everything committed before its term began.
    ///
    /// A new leader holds acknowledged entries it has not applied yet. Serving requests before
    /// then would answer from a state that misses them (an unknown stream, a repeated receipt).
    /// The leader's first entry follows all of them, so having applied an entry of its own term
    /// proves that they are applied.
    #[must_use]
    pub fn is_serving(&self) -> bool {
        self.leading_term()
            .is_some_and(|term| self.progress.term.load(Ordering::Acquire) == term)
    }

    /// Whether this node serves and heard from a majority within its lease.
    ///
    /// Without such a sign it asks the peers, and waits for their answers at most one
    /// [`RaftTiming::rpc_timeout`].
    pub async fn leads_majority(&self) -> bool {
        let deadline = Instant::now() + self.timing.rpc_timeout;
        let mut asked = false;
        while self.is_serving() {
            let heard = self.peers.is_empty()
                || self
                    .metrics(|m| {
                        m.last_quorum_acked
                            .map(|at| openraft::Instant::elapsed(&*at))
                    })
                    .flatten()
                    .is_some_and(|ago| ago < self.lease());
            if heard {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            if !asked {
                asked = true;
                let Ok(core) = self.core().await else {
                    return false;
                };
                let _ = core.trigger().heartbeat().await;
            }
            tokio::time::sleep(POLL).await;
        }
        false
    }

    /// Returns the last known leader, if any.
    #[must_use]
    pub fn leader_hint(&self) -> Option<NodeId> {
        self.metrics(|m| m.current_leader)
            .flatten()
            .filter(|leader| *leader != self.node_id || self.is_leader())
    }

    /// How many times this node saw a member begin to lead since it started. A member that leads
    /// again in a later term counts again.
    #[must_use]
    pub fn leaders_seen(&self) -> u64 {
        self.progress.leaders.load(Ordering::Relaxed)
    }

    /// Time since a majority last answered this node. `None` unless it leads and has peers.
    #[must_use]
    pub fn majority_age(&self) -> Option<Duration> {
        if self.peers.is_empty() || !self.is_leader() {
            return None;
        }
        self.metrics(|m| {
            m.last_quorum_acked
                .map(|at| openraft::Instant::elapsed(&*at))
        })
        .flatten()
    }

    const fn quorum_size(&self) -> usize {
        let total = self.peers.len() + 1;
        (total / 2) + 1
    }

    fn not_leader(&self) -> LogError {
        LogError::NotLeader {
            leader_id: self.leader_hint(),
        }
    }

    /// Returns a snapshot of this node's Raft state.
    pub async fn status(&self) -> ClusterStatus {
        // A core that cannot start leaves a follower without a leader, which is what it is.
        let _ = self.core().await;
        let applied = self.progress.index.load(Ordering::Acquire);
        let base = self.journal.base();
        let role = match self.metrics(|m| m.state) {
            Some(ServerState::Leader) if self.is_leader() => RaftRole::Leader,
            Some(ServerState::Candidate) => RaftRole::Candidate,
            _ => RaftRole::Follower,
        };
        ClusterStatus {
            node_id: self.node_id,
            role,
            current_term: self.current_term(),
            leader_id: self.leader_hint(),
            commit_index: self
                .metrics(|m| m.local_committed.map_or(0, |c| c.index))
                .unwrap_or(0)
                .max(applied),
            last_applied: applied,
            log_len: usize::try_from(self.journal.last_index() - base).unwrap_or(usize::MAX),
            log_base: base,
            durable_index: self.journal.durable_index(),
            match_index: if role == RaftRole::Leader {
                self.matched()
            } else {
                BTreeMap::new()
            },
            peers: self.peers.clone(),
        }
    }

    /// Highest index each peer is known to hold durably.
    fn matched(&self) -> BTreeMap<NodeId, u64> {
        self.metrics(|m| matched(m, self.peers.iter().copied()))
            .unwrap_or_default()
    }

    /// Asks the cluster to elect this node, and waits for the result.
    ///
    /// Members vote for nobody else while they hold a live leader's lease (twice
    /// [`RaftTiming::election_min`] since they last heard from it). So this waits for the lease
    /// of a leader that is gone to run out, and returns `false` after a while if one is alive.
    /// Returns `true` once this node leads and, unless the quorum is lost again, serves.
    pub async fn start_election(self: &Arc<Self>) -> bool {
        let Ok(core) = self.core().await else {
            return false;
        };
        let links = Arc::clone(self.links().await);
        let deadline = Instant::now() + self.lease() * 2 + self.timing.rpc_timeout * 2;
        while !self.is_leader() {
            if self.resigned.load(Ordering::Acquire)
                || self.is_faulted()
                || Instant::now() >= deadline
            {
                return false;
            }
            let asked = Instant::now();
            // A round that asks first: a refused one leaves every term as it was.
            if core.trigger().elect(true).await.is_err() {
                return false;
            }
            let mut answered = None;
            loop {
                // The core answers only after it wrote the vote, however slow the disk is. The
                // metrics are stale until then, and asking again would discard that vote.
                let state = core.with_raft_state(|s| s.server_state);
                let left = deadline.saturating_duration_since(Instant::now());
                let Ok(Ok(state)) = tokio::time::timeout(left, state).await else {
                    return self.is_leader();
                };
                let since = answered.get_or_insert_with(Instant::now).elapsed();
                let candidate = state == ServerState::Candidate;
                // While this node's own lease lives, the core sends nothing.
                let idle = !candidate && links.peers().all(|(_, p)| p.vote_sent < Some(asked));
                let settled =
                    !candidate && links.peers().all(|(_, p)| p.vote_settled >= Some(asked));
                if self.is_leader()
                    || since >= self.timing.rpc_timeout
                    || (idle && since >= POLL * 4)
                    || (settled && since >= POLL * 4)
                {
                    break;
                }
                tokio::time::sleep(POLL).await;
            }
        }
        let deadline = Instant::now() + self.timing.commit_timeout;
        while self.is_leader() && !self.is_serving() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        self.is_leader()
    }

    /// Stops this node from leading or standing for election.
    ///
    /// Call it when the process begins to shut down, so a draining member does not keep
    /// the cluster waiting on a leader that no longer serves requests. The others elect a leader
    /// once this node's lease runs out.
    pub async fn resign(&self) {
        self.resigned.store(true, Ordering::Release);
        if let Ok(core) = self.core().await {
            core.runtime_config().elect(false);
            core.runtime_config().heartbeat(false);
        }
    }

    /// Handles an incoming `RequestVote` RPC from a candidate peer.
    pub async fn handle_request_vote(&self, req: RequestVoteRequest) -> RequestVoteResponse {
        let reply = match self.core().await {
            Ok(core) if req.pre_vote => core.pre_vote(req.request).await.ok(),
            Ok(core) => core.vote(req.request).await.ok(),
            Err(_) => None,
        };
        reply.unwrap_or_else(|| {
            let vote = self.journal.vote().unwrap_or_else(|| Vote::new(0, 0));
            RequestVoteResponse::new(vote, None, false)
        })
    }

    /// Handles an incoming `AppendEntries` RPC from the cluster leader.
    ///
    /// An entry is acknowledged only when it is durable in the journal, so it survives a restart.
    pub async fn handle_append_entries(&self, req: AppendEntriesRequest) -> AppendEntriesResponse {
        let core = match self.core().await {
            Ok(core) => core,
            Err(e) => return AppendEntriesResponse::failed(e),
        };
        let AppendEntriesRequest {
            request,
            safe_index,
        } = req;
        let vote = request.vote;
        match core.append_entries(request).await {
            Ok(result) => {
                if result.is_ok() && self.metrics(|m| m.vote < vote) == Some(true) {
                    // Let `status` name the new leader by the time the leader has the answer.
                    let mut rx = core.metrics();
                    let known = async {
                        while rx.borrow_watched().vote < vote && rx.changed().await.is_ok() {}
                    };
                    let _ = tokio::time::timeout(self.timing.heartbeat, known).await;
                }
                if result.is_ok() {
                    self.auto_compact(core, safe_index);
                }
                AppendEntriesResponse::new(result, self.progress.index.load(Ordering::Acquire))
            }
            Err(e) => AppendEntriesResponse::failed(e),
        }
    }

    /// Proposes a durable append batch through Raft quorum consensus.
    ///
    /// # Errors
    /// Returns [`LogError::NotLeader`] if this node is not leader, or [`LogError::NoQuorum`]
    /// if a majority of peers cannot be reached. After `NoQuorum` the entry may still commit.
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
        let command = RaftCommand::AppendBatch {
            stream,
            partition,
            fsync,
            records,
            context,
            dedup,
            first: None,
        };
        self.append_outcome(command).await
    }

    /// Like [`RaftNode::propose_append`], but stores the batch only if its first record gets the
    /// sequence `first`. For records that contain their own position, such as a hash chain: after
    /// [`LogError::NoQuorum`] an earlier batch may still take that position.
    ///
    /// # Errors
    /// Same failures as [`RaftNode::propose_append`], and [`LogError::SequenceMoved`] if the
    /// partition continues elsewhere. Nothing is stored then.
    pub async fn propose_append_at(
        self: &Arc<Self>,
        stream: StreamId,
        partition: u32,
        fsync: FsyncPolicy,
        batch: Vec<LogRecord>,
        first: u64,
    ) -> LogResult<AppendReceipt> {
        let command = RaftCommand::AppendBatch {
            stream,
            partition,
            fsync,
            records: batch.iter().map(ReplicatedRecord::from).collect(),
            context: None,
            dedup: None,
            first: Some(first),
        };
        self.append_outcome(command)
            .await
            .map(|(receipt, _)| receipt)
    }

    /// Like [`RaftNode::propose_append_outcome`] for several batches of one caller, which share
    /// their rounds. They get consecutive places in the log, in this order.
    ///
    /// Returns the result of each. An error that concerns all remaining ones ends the list early.
    /// After [`LogError::NoQuorum`] they may still commit.
    ///
    /// # Errors
    /// Same failures as [`RaftNode::propose_append`]. No batch enters the log then.
    pub async fn propose_appends(
        self: &Arc<Self>,
        stream: &StreamId,
        fsync: FsyncPolicy,
        appends: Vec<Append>,
    ) -> LogResult<Vec<LogResult<(AppendReceipt, bool)>>> {
        let commands = appends.into_iter().map(|append| RaftCommand::AppendBatch {
            stream: stream.clone(),
            partition: append.partition,
            fsync,
            records: vec![ReplicatedRecord::from(&append.record)],
            context: append.context,
            dedup: Some(append.dedup),
            first: None,
        });
        let done = Box::pin(self.propose_all(commands.collect())).await?;
        Ok(done
            .into_iter()
            .map(|result| result.and_then(append_receipt))
            .collect())
    }

    async fn append_outcome(&self, command: RaftCommand) -> LogResult<(AppendReceipt, bool)> {
        append_receipt(Box::pin(self.propose(command)).await?)
    }

    /// Proposes a control command interpreted by the [`ApplyHook`] on every node.
    ///
    /// # Errors
    /// Same failures as [`RaftNode::propose_append`]. Kinds starting with `raft.` are refused.
    pub async fn propose_control(self: &Arc<Self>, kind: String, body: String) -> LogResult<u64> {
        if kind.starts_with(RESERVED) {
            return Err(LogError::InvalidArgument(format!(
                "control kind '{kind}' is reserved"
            )));
        }
        let command = RaftCommand::Control { kind, body };
        let (index, _, _) = Box::pin(self.propose(command)).await?;
        Ok(index)
    }

    async fn propose(&self, command: RaftCommand) -> LogResult<Written> {
        let mut done = self.propose_all(vec![command]).await?;
        done.pop().unwrap_or_else(|| Err(fault()))
    }

    /// Proposes `commands` at consecutive places in the log. See [`Self::propose_appends`].
    ///
    /// The future is large: callers box it, or every caller up the stack would carry it.
    async fn propose_all(
        &self,
        mut commands: Vec<RaftCommand>,
    ) -> LogResult<Vec<LogResult<Written>>> {
        let core = self.core().await?;
        if !self.is_leader() {
            if self.is_faulted() {
                return Err(fault());
            }
            return Err(self.not_leader());
        }
        // The entries before one that is too large still go.
        let sizes = commands.iter().map(RaftCommand::approx_bytes);
        let too_large = sizes.enumerate().find(|(_, size)| *size > MAX_ENTRY_BYTES);
        let too_large = too_large.map(|(at, size)| {
            commands.truncate(at);
            let max = MAX_ENTRY_BYTES;
            LogError::RecordTooLarge { size, max }
        });
        if let Some(e) = too_large {
            if commands.is_empty() {
                return Err(e);
            }
            let mut done = Box::pin(self.propose_all(commands)).await?;
            if done.iter().all(Result::is_ok) {
                done.push(Err(e));
            }
            return Ok(done);
        }
        let started = Instant::now();
        let commands: Vec<Proposal> = commands
            .into_iter()
            .map(|command| Proposal(Arc::new(command)))
            .collect();
        loop {
            let mut done = Vec::with_capacity(commands.len());
            match self.write(core, started, &commands, &mut done).await {
                // The leader heard from no majority lately, for example because nobody sends
                // heartbeats. Nothing was appended, so asking again is safe once it has.
                Ok(true) => {
                    let _ = core.trigger().heartbeat().await;
                    tokio::time::sleep(POLL).await;
                    if !self.is_leader() {
                        return Err(self.not_leader());
                    }
                    // Each answer comes at once, so the wait for one never notices this.
                    self.check_quorum(started).await?;
                }
                Ok(false) => return Ok(done),
                Err(e) if done.is_empty() => return Err(e),
                Err(e) => {
                    done.push(Err(e));
                    return Ok(done);
                }
            }
        }
    }

    /// Writes `commands` once and collects their results. True if the leader refused them all
    /// because its lease has expired.
    async fn write(
        &self,
        core: &Core,
        mut started: Instant,
        commands: &[Proposal],
        done: &mut Vec<LogResult<Written>>,
    ) -> LogResult<bool> {
        let stopped = |e: Fatal<TypeConfig>| {
            tracing::error!(error = %e, "consensus stopped");
            fault()
        };
        let write = core.client_write_many(commands.iter().cloned(), WriteOption::default());
        let mut results = (self.unless_quorum_lost(started, write).await?).map_err(stopped)?;
        while let Some(result) = self.unless_quorum_lost(started, results.next()).await? {
            done.push(match result.map_err(stopped)? {
                Ok(written) => {
                    // The limit is for one entry, however many are ahead of it.
                    started = Instant::now();
                    let id = written.log_id;
                    Ok((id.index, id.leader_id.term, written.response))
                }
                Err(ClientWriteError::ForwardToLeader(f))
                    if f.reason == ForwardReason::LeaseExpired =>
                {
                    return Ok(true);
                }
                Err(
                    ClientWriteError::ForwardToLeader(f) | ClientWriteError::LogEntryDiscarded(f),
                ) => Err(LogError::NotLeader {
                    leader_id: f.leader_id.filter(|id| *id != self.node_id),
                }),
                Err(e) => Err(err(e)),
            });
        }
        Ok(false)
    }

    /// Waits for `work`, but gives up when [`Self::check_quorum`] fails meanwhile.
    async fn unless_quorum_lost<T>(
        &self,
        started: Instant,
        work: impl Future<Output = T>,
    ) -> LogResult<T> {
        let mut work = pin!(work);
        loop {
            if let Ok(done) = tokio::time::timeout(POLL * 4, work.as_mut()).await {
                return Ok(done);
            }
            self.check_quorum(started).await?;
        }
    }

    /// Fails once the commit timeout has passed since `started`, or when too many peers failed
    /// twice in a row since then for a majority to remain.
    async fn check_quorum(&self, started: Instant) -> LogResult<()> {
        if self.resigned.load(Ordering::Acquire) {
            return Err(self.not_leader());
        }
        let peers: Vec<(NodeId, Peer)> = self.links().await.peers().collect();
        let lost = peers.iter().filter(|(_, p)| p.lost_since(started)).count();
        if self.peers.len() + 1 - lost < self.quorum_size()
            || started.elapsed() >= self.timing.commit_timeout
        {
            return Err(self.no_quorum(started, &peers));
        }
        Ok(())
    }

    fn no_quorum(&self, started: Instant, peers: &[(NodeId, Peer)]) -> LogError {
        let last = self.journal.last_index();
        let matched = self.matched();
        let acks = 1 + peers
            .iter()
            .filter(|(id, p)| {
                p.answered >= Some(started) && matched.get(id).is_some_and(|m| *m >= last)
            })
            .count();
        let needed = self.quorum_size();
        LogError::NoQuorum {
            acks: acks.min(needed - 1),
            needed,
        }
    }

    /// Contacts every peer and waits until each has applied the whole log or has failed to answer.
    ///
    /// Returns the number of nodes, including this leader, that answered.
    ///
    /// # Errors
    /// Returns [`LogError::NotLeader`] if this node is not leader.
    pub async fn heartbeat(self: &Arc<Self>) -> LogResult<usize> {
        let core = self.core().await?;
        let term = self.leading_term().ok_or_else(|| self.not_leader())?;
        let started = Instant::now();
        let deadline = started + self.timing.rpc_timeout * 2;
        let links = Arc::clone(self.links().await);
        // A peer that was unreachable is tried again now instead of after the pause.
        let _ = core
            .trigger()
            .reset_backoff(self.peers.iter().copied())
            .await;
        loop {
            let _ = core.trigger().heartbeat().await;
            tokio::time::sleep(Duration::from_millis(2)).await;
            if self.leading_term() != Some(term) {
                return Err(self.not_leader());
            }
            let last = self.journal.last_index();
            // Published a moment after the answer. `status` and compaction read it.
            let matched = self.matched();
            let (mut answered, mut settled) = (0, 0);
            for (id, peer) in links.peers() {
                let up = peer.answered >= Some(started) && peer.answered >= peer.failed;
                answered += usize::from(up);
                settled += usize::from(if up {
                    peer.applied >= last && matched.get(&id).is_some_and(|m| *m >= last)
                } else {
                    peer.failed >= Some(started)
                });
            }
            if settled == self.peers.len() || Instant::now() >= deadline {
                self.compact_as_leader();
                return Ok(1 + answered);
            }
        }
    }

    /// Starts the background driver: heartbeats while leader, and an election after a randomized
    /// timeout without a leader. Aborting the returned task stops both.
    pub fn spawn_driver(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        struct Driving(std::sync::Weak<RaftNode>);
        impl Driving {
            fn set(&self, on: bool) -> bool {
                let Some(node) = self.0.upgrade() else {
                    return false;
                };
                let on = on && !node.resigned.load(Ordering::Acquire);
                if let Some(core) = node.core.get() {
                    core.0.runtime_config().heartbeat(on);
                    core.0.runtime_config().elect(on);
                }
                on
            }
        }
        impl Drop for Driving {
            fn drop(&mut self) {
                self.set(false);
            }
        }
        let driving = Driving(Arc::downgrade(self));
        tokio::spawn(async move {
            if let Some(node) = driving.0.upgrade()
                && let Err(e) = node.core().await
            {
                tracing::error!(error = %e, "consensus cannot start");
                return;
            }
            if driving.set(true) {
                // openraft keeps the time from here on.
                while let Some(node) = driving.0.upgrade()
                    && !node.resigned.load(Ordering::Acquire)
                {
                    node.compact_as_leader();
                    drop(node);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        })
    }

    /// Makes the commit index durable now, so a restart finds it without searching the applied
    /// data. Returns the highest applied index.
    ///
    /// # Errors
    /// Requires a healthy persistent node and writable storage.
    pub async fn checkpoint(&self) -> LogResult<u64> {
        self.durable_and_healthy()?;
        let applied = self.progress.index.load(Ordering::Acquire);
        self.journal.sync_commit().await?;
        Ok(applied)
    }

    pub(super) fn durable_and_healthy(&self) -> LogResult<()> {
        if !self.journal.is_durable() {
            return Err(err("no durable journal"));
        }
        if self.is_faulted() {
            return Err(err("faulted node"));
        }
        Ok(())
    }

    /// Drops applied entries up to `upto` (inclusive) from the front of the log, in memory and in
    /// the journal. Returns the new base, which can be lower than `upto`: only entries that are
    /// committed, applied and durable on this node go.
    ///
    /// On a leader it refuses while any member has not matched `upto`. A follower cannot know
    /// that, so the caller guarantees that no member will need these entries again: a node that
    /// is behind the base cannot be caught up until snapshots can be transferred. The caller also
    /// keeps `upto` at or below [`ApplyHook::applied_index`]: a restart replays the entries above.
    ///
    /// # Errors
    /// Needs a durable, healthy node; fails if a member still needs the entries or the write fails.
    pub async fn compact_through(&self, upto: u64) -> LogResult<u64> {
        self.durable_and_healthy()?;
        let core = self.core().await?;
        let upto = upto.min(self.progress.index.load(Ordering::Acquire));
        if upto <= self.journal.base() {
            return Ok(self.journal.base());
        }
        if self.is_leader() && self.matched().values().any(|m| *m < upto) {
            return Err(err("a member still needs these entries"));
        }
        purge(core, upto, self.timing.commit_timeout).await?;
        Ok(self.journal.base())
    }

    fn compact_as_leader(&self) {
        if let Some(core) = self.core.get()
            && self.is_leader()
        {
            let safe = self.matched().into_values().min().unwrap_or(u64::MAX);
            self.auto_compact(&core.0, safe);
        }
    }

    /// Drops old entries in the background when `retain_entries` is set and at least that many can
    /// go at once, so each journal write removes a batch. Best effort: a failure leaves the log as
    /// it is.
    fn auto_compact(&self, core: &Core, safe: u64) {
        let Some(retain) = self.timing.retain_entries else {
            return;
        };
        let applied = self.progress.index.load(Ordering::Acquire);
        let upto = safe.min(applied).saturating_sub(retain);
        if upto.saturating_sub(self.journal.base()) < retain.max(1)
            || self.durable_and_healthy().is_err()
            || self.compacting.swap(true, Ordering::AcqRel)
        {
            return;
        }
        let (core, busy) = (core.clone(), Arc::clone(&self.compacting));
        let patience = self.timing.commit_timeout;
        tokio::spawn(async move {
            if let Err(e) = purge(&core, upto, patience).await {
                tracing::warn!(upto, error = %e, "could not drop old entries from the log");
            }
            busy.store(false, Ordering::Release);
        });
    }
}

/// Drops the applied entries up to `upto`, and returns once they are gone.
async fn purge(core: &Core, upto: u64, patience: Duration) -> LogResult<()> {
    // openraft purges what a snapshot covers; the marker says how far this node applied.
    core.trigger().snapshot().await.map_err(err)?;
    core.wait(Some(patience))
        .metrics(
            |m| m.snapshot.is_some_and(|s| s.index >= upto),
            "marker for the purge",
        )
        .await
        .map_err(err)?;
    core.trigger().purge_log(upto).await.map_err(err)?;
    core.wait(Some(patience))
        .metrics(|m| m.purged.is_some_and(|p| p.index >= upto), "purge")
        .await
        .map_err(err)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    /// Asking again while the vote is still being written would start over with a higher term.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_election_waits_for_a_slow_disk() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(EmbeddedLogStore::open(dir.path()).unwrap());
        let node = RaftNode::new(1, vec![], store, Arc::new(crate::SingleNodeTransport));
        let node = Arc::new(node.recover(dir.path()).await.unwrap());
        let stalled = node.journal.stall();
        let election = tokio::spawn({
            let node = Arc::clone(&node);
            async move { node.start_election().await }
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(stalled);
        assert!(election.await.unwrap());
        assert_eq!(node.current_term(), 1);
    }
}
