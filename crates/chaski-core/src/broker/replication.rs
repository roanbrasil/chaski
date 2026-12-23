//! Raft replication of the publish path.
//!
//! In cluster mode every append is proposed to the Raft group and applied to the
//! broker's own segment store on each node. The same applied entry carries the
//! deduplication receipt and, before the first record of a stream, its definition,
//! so a node that takes over as leader already holds the data, the stream and the
//! idempotency state of every acknowledged publication.
//!
//! Consumer cursors, leases and delayed messages stay local to each node.

use std::sync::{Arc, Weak};

use chaski_log::{
    AppendReceipt, ApplyHook, DedupKey, EmbeddedLogStore, FsyncPolicy, IdempotencyRecord, LogError,
    LogRecord, LogResult, RaftCommand, RaftNode, StreamConfig, StreamId, StreamMetadata,
};
use tokio::sync::mpsc;
use tracing::warn;
use twox_hash::XxHash3_64;

use super::Broker;
use crate::error::{BrokerError, BrokerResult};

const ENSURE_STREAM: &str = "stream.ensure";
const MARKER_ID: &str = "applied";

fn marker_stream() -> StreamId {
    StreamId::new("__chaski", "raft")
}

/// Deduplication receipt of one applied entry, waiting for its metadata commit.
type Pending = (u64, Option<(StreamId, String, IdempotencyRecord)>);

/// Replication state attached to a clustered [`Broker`].
#[derive(Debug, Default)]
pub(super) struct Replication {
    /// Receipts applied but not yet committed to the metadata store.
    recent: std::sync::Mutex<std::collections::HashMap<(StreamId, String), IdempotencyRecord>>,
    /// Stream definitions already proposed, keyed to the term and definition hash.
    announced: std::sync::Mutex<std::collections::HashMap<StreamId, (u64, u64)>>,
}

#[derive(Debug)]
struct BrokerHook {
    broker: Weak<Broker>,
    writer: mpsc::UnboundedSender<Pending>,
}

#[async_trait::async_trait]
impl ApplyHook for BrokerHook {
    fn applied_index(&self) -> LogResult<u64> {
        let Some(broker) = self.broker.upgrade() else {
            return Ok(0);
        };
        Ok(broker
            .meta
            .get_idempotency(&marker_stream(), MARKER_ID)?
            .map_or(0, |r| r.sequence))
    }

    async fn applied(
        &self,
        index: u64,
        command: &RaftCommand,
        receipt: Option<&AppendReceipt>,
    ) -> LogResult<()> {
        let Some(broker) = self.broker.upgrade() else {
            return Err(LogError::Raft("broker stopped".to_owned()));
        };
        let work = match (command, receipt) {
            (
                RaftCommand::AppendBatch {
                    stream,
                    context: Some(context),
                    ..
                },
                Some(receipt),
            ) => {
                let (id, payload_sha256): (String, String) = serde_json::from_str(context)?;
                let record = IdempotencyRecord {
                    partition: receipt.partition,
                    sequence: receipt.first_sequence,
                    timestamp_ns: receipt.timestamp_ns,
                    payload_sha256,
                };
                broker
                    .replication
                    .recent
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert((stream.clone(), id.clone()), record.clone());
                broker.notify_stream(stream).await;
                Some((stream.clone(), id, record))
            }
            (RaftCommand::AppendBatch { stream, .. }, _) => {
                broker.notify_stream(stream).await;
                None
            }
            (RaftCommand::Control { kind, body }, _) if kind == ENSURE_STREAM => {
                let adopted: StreamMetadata = serde_json::from_str(body)?;
                broker.meta.adopt_stream(&adopted)?;
                None
            }
            (RaftCommand::Control { .. }, _) => None,
        };
        self.writer
            .send((index, work))
            .map_err(|_| LogError::Raft("replication writer stopped".to_owned()))
    }
}

/// Commits applied receipts to the metadata store off the acknowledgement path.
///
/// Receipts of one drain are committed concurrently so the metadata writer groups
/// them. The applied marker advances only after every receipt up to it is durable.
async fn write_applied(broker: Weak<Broker>, mut work: mpsc::UnboundedReceiver<Pending>) {
    while let Some(first) = work.recv().await {
        let mut batch = vec![first];
        while batch.len() < 512 {
            let Ok(next) = work.try_recv() else {
                break;
            };
            batch.push(next);
        }
        let Some(broker) = broker.upgrade() else {
            return;
        };
        let last = batch.last().map_or(0, |(index, _)| *index);
        let mut commits = tokio::task::JoinSet::new();
        for (_, item) in batch {
            let Some((stream, id, record)) = item else {
                continue;
            };
            let broker = Arc::clone(&broker);
            commits.spawn(async move {
                let result = broker.commits.publish(&stream, &id, &record).await;
                if result.is_ok() {
                    let mut recent = broker
                        .replication
                        .recent
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if recent.get(&(stream.clone(), id.clone())) == Some(&record) {
                        recent.remove(&(stream, id));
                    }
                }
                result
            });
        }
        let mut durable = true;
        while let Some(result) = commits.join_next().await {
            if !matches!(result, Ok(Ok(()))) {
                durable = false;
            }
        }
        if !durable {
            // The receipts stay in memory. A restart replays them from the journal.
            warn!(index = last, "replicated receipt was not committed");
            return;
        }
        let marker = IdempotencyRecord {
            partition: 0,
            sequence: last,
            timestamp_ns: 0,
            payload_sha256: String::new(),
        };
        if let Err(e) = broker
            .commits
            .publish(&marker_stream(), MARKER_ID, &marker)
            .await
        {
            warn!(error = %e, "replication marker was not committed");
            return;
        }
    }
}

impl Broker {
    /// Segment store shared with the Raft state machine in cluster mode.
    #[must_use]
    pub fn log_store(&self) -> Arc<EmbeddedLogStore> {
        Arc::clone(&self.log)
    }

    /// Builds the hook that applies committed entries to this broker's metadata.
    ///
    /// Pass it to [`RaftNode::with_hook`] before recovery.
    #[must_use]
    pub fn raft_hook(self: &Arc<Self>) -> Arc<dyn ApplyHook> {
        let (writer, work) = mpsc::unbounded_channel();
        tokio::spawn(write_applied(Arc::downgrade(self), work));
        Arc::new(BrokerHook {
            broker: Arc::downgrade(self),
            writer,
        })
    }

    /// Routes every append of this broker through `node` from now on.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if a node is already attached.
    pub fn attach_raft(&self, node: Arc<RaftNode>) -> BrokerResult<()> {
        self.quorum
            .set(node)
            .map_err(|_| BrokerError::InvalidArgument("raft node already attached".into()))
    }

    /// Returns the attached Raft node in cluster mode.
    #[must_use]
    pub fn raft(&self) -> Option<&Arc<RaftNode>> {
        self.quorum.get()
    }

    /// Whether this member may publish: always on a standalone broker, only the leader in a cluster.
    #[must_use]
    pub fn accepts_writes(&self) -> bool {
        self.raft().is_none_or(|node| node.is_leader())
    }

    /// Fails fast on a node that cannot accept writes.
    pub(super) fn require_leader(&self) -> BrokerResult<()> {
        match self.raft() {
            Some(node) if !node.is_leader() => Err(BrokerError::Log(LogError::NotLeader {
                leader_id: node.leader_hint(),
            })),
            _ => Ok(()),
        }
    }

    /// Receipt applied by Raft whose metadata commit is still in flight.
    pub(super) fn recent_receipt(&self, stream: &StreamId, id: &str) -> Option<IdempotencyRecord> {
        self.raft()?;
        self.replication
            .recent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&(stream.clone(), id.to_owned()))
            .cloned()
    }

    /// Proposes the stream definition, with its original `stream_id`, once per term and definition.
    async fn announce_stream(
        &self,
        node: &Arc<RaftNode>,
        id: &StreamId,
        meta: &StreamMetadata,
        term: u64,
    ) -> LogResult<()> {
        let body = serde_json::to_string(meta)?;
        let stamp = (term, XxHash3_64::oneshot(body.as_bytes()));
        let known = self
            .replication
            .announced
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(id)
            .copied();
        if known != Some(stamp) {
            node.propose_control(ENSURE_STREAM.to_owned(), body).await?;
            self.replication
                .announced
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(id.clone(), stamp);
        }
        Ok(())
    }

    /// Creates a stream and, in cluster mode, returns only after a majority holds its definition.
    ///
    /// A stream without messages therefore survives a change of leader, with the same `stream_id`
    /// on every member. When the quorum cannot be reached the local stream is removed again.
    ///
    /// # Errors
    /// Same failures as [`Broker::create_stream`], plus [`LogError::NotLeader`] and
    /// [`LogError::NoQuorum`] in cluster mode.
    pub async fn create_stream_replicated(
        &self,
        config: StreamConfig,
    ) -> BrokerResult<super::StreamSummary> {
        let Some(node) = self.raft() else {
            return self.create_stream(config);
        };
        self.require_leader()?;
        let summary = self.create_stream(config)?;
        let id = summary.meta.config.id();
        if let Err(e) = self
            .announce_stream(node, &id, &summary.meta, node.current_term())
            .await
        {
            self.meta.delete_stream(&id)?;
            return Err(e.into());
        }
        Ok(summary)
    }

    /// Appends through Raft. Returns `None` on a standalone broker.
    ///
    /// The receipt is returned after a majority holds the record durably and this
    /// node applied it, including its deduplication receipt. The flag tells that an
    /// earlier attempt with the same ID had already stored the record.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn replicate(
        &self,
        id: &StreamId,
        meta: &StreamMetadata,
        partition: u32,
        fsync: FsyncPolicy,
        record: LogRecord,
        message_id: &str,
        payload_sha256: &str,
    ) -> BrokerResult<Option<(AppendReceipt, bool)>> {
        let Some(node) = self.raft() else {
            return Ok(None);
        };
        let term = node.current_term();
        self.announce_stream(node, id, meta, term).await?;
        let context =
            serde_json::to_string(&(message_id, payload_sha256)).map_err(LogError::from)?;
        let dedup = DedupKey {
            key: message_id.to_owned(),
            digest: payload_sha256.to_owned(),
        };
        let outcome = node
            .propose_append_outcome(
                id.clone(),
                partition,
                fsync,
                vec![record],
                Some(context),
                Some(dedup),
            )
            .await;
        match outcome {
            Ok(outcome) => Ok(Some(outcome)),
            Err(LogError::IdempotencyConflict { expected, actual }) => {
                Err(BrokerError::IdempotencyConflict {
                    message_id: message_id.to_owned(),
                    expected_sha256: expected,
                    actual_sha256: actual,
                })
            }
            Err(e) => Err(e.into()),
        }
    }
}
