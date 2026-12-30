//! Raft replication of the publish path.
//!
//! In cluster mode every append is proposed to the Raft group and applied to the
//! broker's own segment store on each node. The same applied entry carries the
//! deduplication receipt and, before the first record of a stream, its definition,
//! so a node that takes over as leader already holds the data, the stream and the
//! idempotency state of every acknowledged publication.
//!
//! Consumer progress travels as control entries of its own, see [`super::consumer`]. Delayed
//! messages are not replicated: a cluster refuses them.

use std::sync::{Arc, Weak};
use std::time::Duration;

use chaski_log::snapshot::{StoreExport, StoreWriter};
use chaski_log::{
    Append, AppendReceipt, ApplyHook, DedupKey, EmbeddedLogStore, FsyncPolicy, IdempotencyRecord,
    LogError, LogRecord, LogResult, RaftCommand, RaftNode, StreamConfig, StreamId, StreamMetadata,
};
use tokio::sync::{mpsc, oneshot};
use tracing::warn;
use twox_hash::XxHash3_64;

use super::consumer::{CONSUMER_OP, ConsumerOp};
use super::{Broker, PublishOutcome};
use crate::cluster_snapshot::{META_FILE, control_file};
use crate::error::{BrokerError, BrokerResult};

/// How long a request waits for a freshly elected leader to apply its inherited entries.
const READY_WAIT: Duration = Duration::from_secs(2);
const ENSURE_STREAM: &str = "stream.ensure";
const MARKER_ID: &str = "applied";

fn marker_stream() -> StreamId {
    StreamId::new("__chaski", "raft")
}

/// Applies replicated control-plane changes that belong to another crate (permissions, schemas).
///
/// Every member calls [`ControlHandler::apply`] for each committed entry of a registered kind,
/// in log order. The change must be deterministic: the leader chooses identifiers and timestamps
/// before it proposes. After a restart entries above the applied marker are delivered again, so
/// the handler must be idempotent.
#[async_trait::async_trait]
pub trait ControlHandler: Send + Sync + std::fmt::Debug {
    /// Applies one committed change.
    ///
    /// # Errors
    /// A failure marks the node as faulted until it restarts and replays.
    async fn apply(&self, kind: &str, body: &str) -> LogResult<()>;

    /// Fixes the state built by [`ControlHandler::apply`] for a cluster snapshot, and only that:
    /// what this node keeps for itself must stay out. Runs between two entries, so it should
    /// only open a read transaction and leave the copying to the returned writer.
    ///
    /// # Errors
    /// Returns storage errors. The default fails, so state without an export stops the snapshot
    /// instead of being left out.
    fn export(&self) -> LogResult<StoreWriter> {
        Err(LogError::Raft(
            "a control handler does not support snapshots".to_owned(),
        ))
    }
}

/// Kind prefixes the broker keeps for itself.
const RESERVED_KINDS: [&str; 4] = ["raft.", "stream.", "consumer.", "broker."];

/// Deduplication receipt of one applied entry, waiting for its metadata commit.
type Pending = (u64, Option<(StreamId, String, IdempotencyRecord)>);

/// Work for [`write_applied`], in log order.
#[derive(Debug)]
enum Work {
    Applied(Pending),
    /// Answers once everything before it is in the metadata store.
    Settled(oneshot::Sender<()>),
}

/// Replication state attached to a clustered [`Broker`].
#[derive(Debug, Default)]
pub(super) struct Replication {
    /// Receipts applied but not yet committed to the metadata store.
    recent: std::sync::Mutex<std::collections::HashMap<(StreamId, String), IdempotencyRecord>>,
    /// Stream definitions already proposed, keyed to the term and definition hash.
    announced: std::sync::Mutex<std::collections::HashMap<StreamId, (u64, u64)>>,
    /// Results of applied consumer entries, collected by the proposing leader.
    pub(super) outcomes: super::consumer::Outcomes,
    /// Handlers of replicated control-plane changes, by kind prefix.
    handlers: std::sync::RwLock<Vec<(String, Arc<dyn ControlHandler>)>>,
}

fn writer_stopped() -> LogError {
    LogError::Raft("replication writer stopped".to_owned())
}

#[derive(Debug)]
struct BrokerHook {
    broker: Weak<Broker>,
    writer: mpsc::UnboundedSender<Work>,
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
            (RaftCommand::Control { kind, body }, _) if kind == CONSUMER_OP => {
                let op: ConsumerOp = serde_json::from_str(body)?;
                let took_effect = op.apply(&broker.meta)?;
                if broker.raft().is_some_and(|node| node.is_leader()) {
                    broker.replication.outcomes.record(index, took_effect);
                }
                None
            }
            (RaftCommand::Control { kind, body }, _) => {
                let handler = broker
                    .replication
                    .handlers
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .iter()
                    .find(|(prefix, _)| kind.starts_with(prefix.as_str()))
                    .map(|(_, handler)| Arc::clone(handler));
                if let Some(handler) = handler {
                    handler.apply(kind, body).await?;
                }
                None
            }
        };
        self.writer
            .send(Work::Applied((index, work)))
            .map_err(|_| writer_stopped())
    }

    async fn export(&self) -> LogResult<Vec<StoreExport>> {
        let Some(broker) = self.broker.upgrade() else {
            return Err(LogError::Raft("broker stopped".to_owned()));
        };
        let (settled, wait) = oneshot::channel();
        self.writer
            .send(Work::Settled(settled))
            .map_err(|_| writer_stopped())?;
        wait.await.map_err(|_| writer_stopped())?;
        let mut stores = vec![StoreExport::new(
            META_FILE.to_owned(),
            broker.meta.export()?,
        )];
        let handlers = broker
            .replication
            .handlers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (prefix, handler) in handlers.iter() {
            stores.push(StoreExport::new(control_file(prefix), handler.export()?));
        }
        Ok(stores)
    }
}

/// Commits applied receipts to the metadata store off the acknowledgement path.
///
/// Receipts of one drain are committed concurrently so the metadata writer groups
/// them. The applied marker advances only after every receipt up to it is durable.
async fn write_applied(broker: Weak<Broker>, mut work: mpsc::UnboundedReceiver<Work>) {
    while let Some(first) = work.recv().await {
        let mut batch = Vec::new();
        let mut waiting = None;
        let mut next = Some(first);
        while let Some(item) = next {
            match item {
                Work::Applied(pending) => batch.push(pending),
                Work::Settled(answer) => {
                    waiting = Some(answer);
                    break;
                }
            }
            next = (batch.len() < 512).then(|| work.try_recv().ok()).flatten();
        }
        let Some(last) = batch.last().map(|(index, _)| *index) else {
            // Everything earlier was committed, or this task would have ended.
            if let Some(answer) = waiting {
                let _ = answer.send(());
            }
            continue;
        };
        let Some(broker) = broker.upgrade() else {
            return;
        };
        let mut commits = tokio::task::JoinSet::new();
        for (_, item) in batch {
            let Some((stream, id, record)) = item else {
                continue;
            };
            let broker = Arc::clone(&broker);
            commits.spawn(async move {
                let result = broker.commits.publish(&stream, &id, &record, true).await;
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
            .publish(&marker_stream(), MARKER_ID, &marker, true)
            .await
        {
            warn!(error = %e, "replication marker was not committed");
            return;
        }
        if let Some(answer) = waiting {
            let _ = answer.send(());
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
        self.raft().is_none_or(|node| node.is_serving())
    }

    /// Whether a publication would succeed now: like [`Broker::accepts_writes`], and in a cluster
    /// the leader also reaches a majority. The answer can take as long as one call to a peer.
    pub async fn can_publish(&self) -> bool {
        match self.raft() {
            Some(node) => node.leads_majority().await,
            None => true,
        }
    }

    /// Fails fast on a node that cannot accept writes.
    pub(super) fn require_leader(&self) -> BrokerResult<()> {
        match self.raft() {
            // A leader that has not applied its inherited entries answers as if no leader is known:
            // the condition is temporary and the caller retries.
            Some(node) if !node.is_serving() => Err(BrokerError::Log(LogError::NotLeader {
                leader_id: node.leader_hint().filter(|_| !node.is_leader()),
            })),
            _ => Ok(()),
        }
    }

    /// Like [`Broker::require_leader`], but waits briefly for a leader that has just been elected.
    ///
    /// A new leader first applies what was acknowledged before its term. The wait is short; a
    /// node that is not the leader, or that stays unready, answers a retryable `NotLeader`.
    ///
    /// # Errors
    /// Returns [`LogError::NotLeader`] as described. A standalone broker is always ready.
    pub async fn ready_leader(&self) -> BrokerResult<()> {
        let Some(node) = self.raft() else {
            return Ok(());
        };
        let deadline = tokio::time::Instant::now() + READY_WAIT;
        while !node.is_serving() {
            if !node.is_leader() || tokio::time::Instant::now() >= deadline {
                return self.require_leader();
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        Ok(())
    }

    /// Receipt applied by Raft whose metadata commit is still in flight.
    pub(crate) fn recent_receipt(&self, stream: &StreamId, id: &str) -> Option<IdempotencyRecord> {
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
        self.ready_leader().await?;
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

    /// Registers the handler of replicated control-plane entries whose kind starts with `prefix`.
    ///
    /// Register before the node recovers, so entries replayed at startup reach the handler.
    ///
    /// # Errors
    /// Rejects an empty prefix, one the broker reserves, and one that overlaps a registered prefix.
    pub fn register_control_handler(
        &self,
        prefix: &str,
        handler: Arc<dyn ControlHandler>,
    ) -> BrokerResult<()> {
        if prefix.is_empty() || RESERVED_KINDS.iter().any(|r| prefix.starts_with(r)) {
            return Err(BrokerError::InvalidArgument(format!(
                "control prefix '{prefix}' is empty or reserved"
            )));
        }
        let mut handlers = self
            .replication
            .handlers
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if handlers
            .iter()
            .any(|(known, _)| known.starts_with(prefix) || prefix.starts_with(known.as_str()))
        {
            return Err(BrokerError::InvalidArgument(format!(
                "control prefix '{prefix}' overlaps a registered one"
            )));
        }
        handlers.push((prefix.to_owned(), handler));
        Ok(())
    }

    /// Replicates one control-plane change and returns after a majority committed it and this
    /// node applied it. A standalone broker applies nothing and returns `false`: the caller
    /// then writes locally as before.
    ///
    /// # Errors
    /// Fails with `NotLeader` on a follower, `NoQuorum` without a majority, and
    /// `InvalidArgument` for a kind no handler is registered for.
    pub async fn replicate_control(&self, kind: &str, body: String) -> BrokerResult<bool> {
        let Some(node) = self.raft() else {
            return Ok(false);
        };
        let known = self
            .replication
            .handlers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|(prefix, _)| kind.starts_with(prefix.as_str()));
        if !known {
            return Err(BrokerError::InvalidArgument(format!(
                "no control handler for kind '{kind}'"
            )));
        }
        self.ready_leader().await?;
        node.propose_control(kind.to_owned(), body).await?;
        Ok(true)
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

    /// Like [`Self::replicate`] for new events of one caller, in order. The list ends after an
    /// error that concerns all remaining events.
    pub(super) async fn replicate_all(
        &self,
        id: &StreamId,
        meta: &StreamMetadata,
        events: Vec<NewEvent>,
    ) -> BrokerResult<Vec<BrokerResult<PublishOutcome>>> {
        let Some(node) = self.raft() else {
            return Err(LogError::Raft("not a cluster".to_owned()).into());
        };
        self.announce_stream(node, id, meta, node.current_term())
            .await?;
        let mut ids = Vec::with_capacity(events.len());
        let mut appends = Vec::with_capacity(events.len());
        for event in events {
            let context = serde_json::to_string(&(&event.message_id, &event.payload_sha256))
                .map_err(LogError::from)?;
            ids.push(event.message_id.clone());
            appends.push(Append {
                partition: event.partition,
                record: event.record,
                context: Some(context),
                dedup: DedupKey {
                    key: event.message_id,
                    digest: event.payload_sha256,
                },
            });
        }
        let done = node
            .propose_appends(id, meta.config.fsync_policy, appends)
            .await?;
        Ok(ids
            .into_iter()
            .zip(done)
            .map(|(message_id, result)| match result {
                Ok((receipt, deduplicated)) => Ok(PublishOutcome {
                    message_id,
                    partition: receipt.partition,
                    sequence: receipt.first_sequence,
                    timestamp_ns: receipt.timestamp_ns,
                    deduplicated,
                }),
                Err(LogError::IdempotencyConflict { expected, actual }) => {
                    Err(BrokerError::IdempotencyConflict {
                        message_id,
                        expected_sha256: expected,
                        actual_sha256: actual,
                    })
                }
                Err(e) => Err(e.into()),
            })
            .collect())
    }
}

/// An event without a receipt, ready for the log.
pub(super) struct NewEvent {
    pub(super) partition: u32,
    pub(super) message_id: String,
    pub(super) payload_sha256: String,
    pub(super) record: LogRecord,
}
