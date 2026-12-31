//! Network for openraft on top of [`RaftTransport`].
// openraft declares its network traits with async functions.
#![allow(clippy::unused_async_trait_impl)]

use std::collections::BTreeMap;
use std::fmt::Display;
use std::future::Future;
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use openraft::RaftMetrics;
use openraft::async_runtime::WatchReceiver;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{Backoff, RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{AppendResult, SnapshotResponse, VoteRequest, VoteResponse};
use openraft::type_config::alias::{SnapshotOf, VoteOf, WatchReceiverOf};

use super::types::{TypeConfig, Vote};
use super::{
    AppendEntriesRequest, NodeId, RaftEntry, RaftTiming, RaftTransport, RequestVoteRequest,
};

/// Payload bytes of the first batch to a peer. Later batches grow while the peer keeps up.
const FIRST_BATCH_BYTES: usize = 256 * 1024;
/// Slowest link, in payload bytes per second, over which one large entry still gets through.
const SLOWEST_LINK: usize = 256 * 1024;

/// What the RPCs to one peer have shown. Times are when the RPC was sent.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Peer {
    /// Newest `AppendEntries` the peer accepted.
    pub(super) answered: Option<Instant>,
    /// Newest `AppendEntries` that failed.
    pub(super) failed: Option<Instant>,
    /// The failure before `failed`, when no answer came between the two.
    failed_before: Option<Instant>,
    /// Newest applied index the peer reported.
    pub(super) applied: u64,
    pub(super) vote_sent: Option<Instant>,
    /// Newest vote request that was answered or failed.
    pub(super) vote_settled: Option<Instant>,
    /// Payload bytes that one batch may carry, once a batch showed what the link can take.
    batch_bytes: Option<usize>,
}

impl Peer {
    /// Whether two RPCs in a row, both sent after `since`, failed.
    pub(super) fn lost_since(&self, since: Instant) -> bool {
        self.failed_before.is_some_and(|at| at >= since)
    }
}

/// Drops entries from the end until the rest fits into `limit`, but keeps at least one.
/// Returns the payload bytes that are left.
fn shorten(entries: &mut Vec<RaftEntry>, limit: usize) -> usize {
    let mut total = 0usize;
    let mut kept = 0;
    for entry in entries.iter() {
        let with = total.saturating_add(entry.approx_bytes());
        if kept > 0 && with > limit {
            break;
        }
        total = with;
        kept += 1;
    }
    entries.truncate(kept);
    total
}

/// Batch size after one of `sent` bytes took `took`, or no answer came in time (`None`).
fn next_batch(
    limit: usize,
    max: usize,
    sent: usize,
    took: Option<Duration>,
    rpc: Duration,
) -> usize {
    match took {
        None => (sent.min(limit) / 2).max(1),
        // Only a batch that nearly filled the limit shows that the link can take more.
        Some(took) if took < rpc / 4 && sent >= limit / 2 => limit.saturating_mul(2).min(max),
        Some(_) => limit,
    }
}

pub(super) type MetricsReceiver = WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>;

/// Highest index each of `peers` is known to hold durably. Only a leader knows any.
pub(super) fn matched(
    metrics: &RaftMetrics<TypeConfig>,
    peers: impl Iterator<Item = NodeId>,
) -> BTreeMap<NodeId, u64> {
    let index = |id| Some(metrics.replication.as_ref()?.get(&id)?.as_ref()?.index);
    peers.map(|id| (id, index(id).unwrap_or(0))).collect()
}

pub(super) struct Links {
    transport: Arc<dyn RaftTransport>,
    timing: RaftTiming,
    peers: BTreeMap<NodeId, StdMutex<Peer>>,
    /// Metrics of this node's core, set once it runs.
    metrics: OnceLock<MetricsReceiver>,
}

impl std::fmt::Debug for Links {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Links")
            .field("peers", &self.peers)
            .finish_non_exhaustive()
    }
}

impl Links {
    pub(super) fn new(
        transport: Arc<dyn RaftTransport>,
        timing: RaftTiming,
        peers: &[NodeId],
    ) -> Self {
        Self {
            transport,
            timing,
            peers: peers.iter().map(|id| (*id, StdMutex::default())).collect(),
            metrics: OnceLock::new(),
        }
    }

    pub(super) fn watch(&self, metrics: MetricsReceiver) {
        let _ = self.metrics.set(metrics);
    }

    /// Lowest index every other member has matched while this node leads with `vote`, else 0.
    fn safe_index(&self, vote: &Vote) -> u64 {
        let Some(rx) = self.metrics.get() else {
            return 0;
        };
        let metrics = rx.borrow_watched();
        // The metrics lag behind the core. What an earlier term matched proves nothing now.
        if metrics.vote != *vote {
            return 0;
        }
        let held = matched(&metrics, self.peers.keys().copied());
        held.into_values().min().unwrap_or(0)
    }

    pub(super) fn peers(&self) -> impl Iterator<Item = (NodeId, Peer)> {
        self.peers.iter().map(|(id, p)| (*id, *guard(p)))
    }

    fn update(&self, peer: NodeId, change: impl FnOnce(&mut Peer)) {
        if let Some(p) = self.peers.get(&peer) {
            change(&mut guard(p));
        }
    }
}

fn guard(peer: &StdMutex<Peer>) -> MutexGuard<'_, Peer> {
    peer.lock().unwrap_or_else(PoisonError::into_inner)
}

fn unreachable(reason: impl Display) -> Unreachable<TypeConfig> {
    Unreachable::from_string(reason)
}

#[derive(Debug, Clone)]
pub(super) struct Network(pub(super) Arc<Links>);

impl RaftNetworkFactory<TypeConfig> for Network {
    type Network = PeerClient;

    async fn new_client(&mut self, target: NodeId, _node: &openraft::EmptyNode) -> PeerClient {
        PeerClient {
            target,
            links: Arc::clone(&self.0),
        }
    }
}

#[derive(Debug)]
pub(super) struct PeerClient {
    target: NodeId,
    links: Arc<Links>,
}

impl PeerClient {
    async fn ballot(
        &self,
        request: VoteRequest<TypeConfig>,
        pre_vote: bool,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let sent = Instant::now();
        self.links.update(self.target, |p| p.vote_sent = Some(sent));
        let call = self
            .links
            .transport
            .request_vote(self.target, RequestVoteRequest { pre_vote, request });
        let reply = tokio::time::timeout(self.links.timing.rpc_timeout, call).await;
        self.links
            .update(self.target, |p| p.vote_settled = Some(sent));
        match reply {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(e)) => Err(unreachable(e).into()),
            Err(_) => Err(unreachable("vote request timed out").into()),
        }
    }
}

impl RaftNetworkV2<TypeConfig> for PeerClient {
    type SnapshotData = ();

    async fn append_entries(
        &mut self,
        mut request: openraft::raft::AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        // openraft suggests the heartbeat interval as the deadline. A follower that has to write
        // a batch to a busy disk needs longer, so the configured RPC timeout applies.
        //
        // A batch that is too long for the link would time out at every attempt. So a batch
        // shrinks after a timeout, and an entry that cannot be split gets time for its size.
        // openraft goes on after the last entry the reply names.
        let timing = &self.links.timing;
        let max = timing.max_batch_bytes.max(1);
        let limit = self
            .links
            .peers
            .get(&self.target)
            .and_then(|p| guard(p).batch_bytes)
            .unwrap_or(FIRST_BATCH_BYTES)
            .min(max);
        let bytes = shorten(&mut request.entries, limit);
        let entries = request.entries.len();
        let deadline = if entries == 1 {
            timing.rpc_timeout + Duration::from_millis((bytes * 1000 / SLOWEST_LINK) as u64)
        } else {
            timing.rpc_timeout
        };
        let resized =
            |took| (entries > 0).then(|| next_batch(limit, max, bytes, took, timing.rpc_timeout));
        let sent = Instant::now();
        let request = AppendEntriesRequest {
            safe_index: self.links.safe_index(&request.vote),
            request,
        };
        let call = self.links.transport.append_entries(self.target, request);
        let mut batch_bytes = None;
        let reply = match tokio::time::timeout(deadline, call).await {
            Ok(Ok(reply)) => {
                batch_bytes = resized(Some(sent.elapsed()));
                let applied = reply.applied;
                reply.into_result().map(|result| (result, applied))
            }
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => {
                batch_bytes = resized(None);
                Err("append request timed out".to_owned())
            }
        };
        self.links.update(self.target, |p| {
            p.batch_bytes = batch_bytes.or(p.batch_bytes);
        });
        match reply {
            Ok((result, applied)) => {
                self.links.update(self.target, |p| {
                    p.answered = p.answered.max(Some(sent));
                    p.failed_before = None;
                    p.applied = p.applied.max(applied);
                });
                Ok(result)
            }
            Err(e) => {
                self.links.update(self.target, |p| {
                    if p.failed > p.answered {
                        p.failed_before = p.failed;
                    }
                    p.failed = p.failed.max(Some(sent));
                });
                Err(unreachable(e).into())
            }
        }
    }

    async fn vote(
        &mut self,
        request: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.ballot(request, false).await
    }

    async fn pre_vote(
        &mut self,
        request: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.ballot(request, true).await
    }

    async fn full_snapshot(
        &mut self,
        _vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, ()>,
        _cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        tracing::warn!(
            peer = self.target,
            purged = ?snapshot.meta.last_log_id,
            "peer needs entries that were dropped; snapshot transfer is not supported"
        );
        Err(unreachable("snapshot transfer is not supported").into())
    }

    fn backoff(&self) -> Option<Backoff> {
        Some(Backoff::new(std::iter::repeat(self.links.timing.heartbeat)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_batch_shrinks_after_a_timeout_and_grows_while_the_link_keeps_up() {
        let rpc = Duration::from_secs(1);
        let fast = Some(Duration::from_millis(10));
        assert_eq!(next_batch(1000, 4000, 900, None, rpc), 450);
        assert_eq!(next_batch(1, 4000, 90_000, None, rpc), 1);
        assert_eq!(next_batch(1000, 4000, 900, fast, rpc), 2000);
        assert_eq!(next_batch(3000, 4000, 2900, fast, rpc), 4000);
        // A small or a slow batch proves nothing about a larger one.
        assert_eq!(next_batch(1000, 4000, 100, fast, rpc), 1000);
        assert_eq!(next_batch(1000, 4000, 900, Some(rpc / 2), rpc), 1000);
    }
}
