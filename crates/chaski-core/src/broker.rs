//! Core broker engine: streams, idempotent publish, consumer groups,
//! visibility timeouts, redelivery with backoff, DLQ, delayed messages, and request-reply.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use chaski_log::{
    CompactionStats, DelayedRecord, EmbeddedLogStore, InFlightRecord, LogRecord, LogStore,
    MetaStore, StoredRecord, StreamConfig, StreamId, StreamMetadata,
};
use chaski_proto::v1::{CloudEventEnvelope, Delivery, StartPosition};
use sha2::{Digest, Sha256};
use tokio::sync::{OwnedMutexGuard, RwLock, broadcast, mpsc};
use tracing::{debug, warn};
use twox_hash::XxHash3_64;
use uuid::Uuid;

use crate::envelope::{
    envelope_to_log_record, normalize_envelope, normalize_namespace, now_ns,
    stored_record_to_envelope,
};
use crate::error::{BrokerError, BrokerResult};
use crate::finish::finish;
use crate::pressure::Admission;
use crate::receipts::{MAX_UNSETTLED, SETTLE_TICKS};

mod close;
mod consumer;
mod replication;
pub use replication::ControlHandler;

/// Stream that holds the security audit chain.
pub(crate) const SECURITY_AUDIT_STREAM: &str = "_sys.audit.security";
/// Payload bytes after which a history read stops adding events.
pub(crate) const MAX_READ_BYTES: usize = 8 * 1024 * 1024;
const BROADCAST_CAPACITY: usize = 4096;

/// Result of publishing an event to a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishOutcome {
    /// Assigned or caller-provided message ID.
    pub message_id: String,
    /// Target partition index.
    pub partition: u32,
    /// Assigned monotonic sequence (`0` if scheduled for future delayed delivery).
    pub sequence: u64,
    /// Commit timestamp in nanoseconds.
    pub timestamp_ns: i64,
    /// `true` if this `message_id` was already committed and deduplicated.
    pub deduplicated: bool,
}

/// Result of nacking an in-flight delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NackOutcome {
    /// `true` if the delivery will be retried after backoff.
    pub requeued: bool,
    /// `true` if `max_deliveries` was reached and the message was routed to `<stream>.dlq`.
    pub dead_lettered: bool,
}

/// Summary statistics for a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSummary {
    /// Stream metadata (config + `created_at`).
    pub meta: StreamMetadata,
    /// Total messages across all partitions.
    pub total_messages: u64,
    /// Total bytes on disk across all partitions.
    pub total_bytes: u64,
}

/// Summary of a consumer group on a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerGroupSummary {
    /// Namespace.
    pub namespace: String,
    /// Stream name.
    pub stream: String,
    /// Consumer group name.
    pub group: String,
    /// Committed cursor per partition.
    pub committed_offsets: BTreeMap<u32, u64>,
    /// Number of currently unacknowledged in-flight deliveries.
    pub in_flight_count: u64,
}

/// Parameters for starting a subscription.
#[derive(Debug, Clone)]
pub struct SubscriptionOptions {
    /// Stream namespace.
    pub namespace: String,
    /// Stream name.
    pub stream: String,
    /// Empty string for ephemeral tail/replay; non-empty for durable consumer group.
    pub consumer_group: String,
    /// Consumer instance identifier.
    pub consumer_id: String,
    /// Starting position when no committed cursor exists (or for ephemeral subscriptions).
    pub start_position: StartPosition,
    /// Starting sequence when `start_position == Sequence`.
    pub start_sequence: u64,
    /// Starting timestamp when `start_position == Timestamp`.
    pub start_timestamp_ns: i64,
    /// Maximum unacknowledged in-flight deliveries per consumer.
    pub max_in_flight: u32,
    /// Visibility timeout override in milliseconds (`0` = use stream default).
    pub visibility_timeout_ms: u64,
    /// Max deliveries override (`0` = use stream default).
    pub max_deliveries: u32,
}

#[derive(Debug, Clone, Copy)]
struct LiveEvent;

/// Result of broker-side schema validation on publish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedSchema {
    /// Global schema ID that validated the payload.
    pub schema_id: u32,
    /// PII field paths declared in the schema contract.
    pub pii_fields: Vec<String>,
}

/// Pluggable schema validator invoked by [`Broker::publish`] for non-schemaless streams.
pub trait SchemaValidator: Send + Sync {
    /// Validates `payload` against the schema for `(namespace, stream)` (or explicit `schema_id`).
    ///
    /// # Errors
    /// Returns [`BrokerError::SchemaValidation`] if the payload does not conform or no schema exists.
    fn validate_publish(
        &self,
        namespace: &str,
        stream: &str,
        schema_id: u32,
        payload: &[u8],
    ) -> BrokerResult<ValidatedSchema>;
}

/// Central Chaski broker engine.
pub struct Broker {
    adaptive: std::sync::OnceLock<Arc<std::sync::Mutex<crate::pressure::Window>>>,
    audit_acks: std::sync::atomic::AtomicBool,
    ingress: std::sync::OnceLock<Arc<tokio::sync::Semaphore>>,
    metadata_path: std::path::PathBuf,
    #[cfg(unix)]
    metadata_identity: (u64, u64),
    /// For work that must outlive its caller, see [`finish`].
    me: std::sync::Weak<Self>,
    started: crate::finish::Started,
    readiness: Arc<tokio::sync::Mutex<()>>,
    pub(crate) commits: chaski_log::meta::batch::CommitQueue,
    lightweight: bool,
    pub(crate) log: Arc<EmbeddedLogStore>,
    writers: std::sync::OnceLock<crate::append_queue::Writers>,
    pub(crate) quorum: std::sync::OnceLock<Arc<chaski_log::RaftNode>>,
    replication: replication::Replication,
    pub(crate) meta: Arc<MetaStore>,
    /// Held while receipts move to `meta.redb`.
    sync_round: Arc<tokio::sync::Mutex<()>>,
    publish_locks: [Arc<tokio::sync::Mutex<()>>; 128],
    /// Set once receipts and log agree again after a restart.
    pub(crate) receipts_checked:
        tokio::sync::OnceCell<HashMap<StreamId, tokio::sync::OnceCell<()>>>,
    // Keep a handoff, its ACK/NACK and expiration ordered on this leader.
    delivery_locks: [tokio::sync::Mutex<()>; 128],
    members: RwLock<HashMap<(StreamId, String), Vec<Uuid>>>,
    rr_counter: AtomicU64,
    notifiers: RwLock<HashMap<StreamId, broadcast::Sender<LiveEvent>>>,
    schema_validator: RwLock<Option<Arc<dyn SchemaValidator>>>,
}

impl std::fmt::Debug for Broker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Broker")
            .field("log", &self.log)
            .finish_non_exhaustive()
    }
}

/// The lock that serializes publications of an event ID.
pub(crate) fn publish_slot(id: &str) -> usize {
    usize::from(XxHash3_64::oneshot(id.as_bytes()).to_le_bytes()[0]) % 128
}

impl Broker {
    /// Check the metadata path and one indexed read without scanning streams or writing.
    /// Keep the lock in the blocking task so a stuck disk cannot pile up worker jobs.
    pub async fn storage_ready(&self) -> bool {
        let check = async {
            let guard = self.readiness.clone().lock_owned().await;
            let path = self.metadata_path.clone();
            let meta = self.meta.clone();
            #[cfg(unix)]
            let expected = self.metadata_identity;
            tokio::task::spawn_blocking(move || {
                let _guard = guard;
                let Ok(stat) = path.metadata() else {
                    return false;
                };
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if (stat.dev(), stat.ino()) != expected {
                        return false;
                    }
                }
                stat.is_file()
                    && stat.len() > 0
                    && !stat.permissions().readonly()
                    && meta
                        .get_stream(&StreamId::new("default", "__readiness"))
                        .is_ok()
            })
            .await
            .unwrap_or(false)
        };
        tokio::time::timeout(Duration::from_millis(750), check)
            .await
            .unwrap_or(false)
    }

    /// Opens a [`Broker`] rooted at `data_dir` and spawns background maintenance tasks
    /// (group-commit interval fsync and delayed message promotion).
    ///
    /// # Errors
    /// Returns [`BrokerError::Log`] if storage initialization fails.
    pub fn open(data_dir: impl AsRef<Path>) -> BrokerResult<Arc<Self>> {
        Self::open_profile(data_dir, false, None)
    }

    /// Open a local queue with one outstanding delivery per durable subscriber.
    ///
    /// # Errors
    /// Returns a storage error if opening the data directory fails.
    pub fn open_lightweight(data_dir: impl AsRef<Path>) -> BrokerResult<Arc<Self>> {
        Self::open_profile(data_dir, true, None)
    }

    /// Open a broker with an optional previously initialized metadata volume.
    ///
    /// # Errors
    /// Fails on missing or mismatched storage, or a metadata open error.
    pub fn open_profile(
        data_dir: impl AsRef<Path>,
        lightweight: bool,
        metadata_dir: Option<&Path>,
    ) -> BrokerResult<Arc<Self>> {
        Self::open_backend(data_dir.as_ref(), lightweight, metadata_dir, None)
    }

    /// Open a dedicated embedded data plane with Raft-backed publication.
    /// Provision identical streams on each node. Offsets and deduplication remain node-local.
    ///
    /// # Errors
    /// Rejects missing peers or incompatible durable state.
    pub async fn open_quorum(
        root: &Path,
        id: u64,
        peers: Vec<u64>,
        transport: Arc<dyn chaski_log::RaftTransport>,
    ) -> BrokerResult<(Arc<Self>, Arc<chaski_log::RaftNode>)> {
        Self::open_quorum_with(root, id, peers, transport, Vec::new()).await
    }

    /// Like [`Broker::open_quorum`], registering control-plane handlers before the node recovers.
    ///
    /// Entries above the applied marker are replayed during recovery. A handler registered
    /// afterwards would miss them, so permissions or schemas must be wired through here.
    ///
    /// # Errors
    /// Same as [`Broker::open_quorum`], and when a handler prefix is invalid.
    pub async fn open_quorum_with(
        root: &Path,
        id: u64,
        peers: Vec<u64>,
        transport: Arc<dyn chaski_log::RaftTransport>,
        handlers: Vec<(String, Arc<dyn ControlHandler>)>,
    ) -> BrokerResult<(Arc<Self>, Arc<chaski_log::RaftNode>)> {
        if peers
            .iter()
            .copied()
            .filter(|p| *p != id)
            .collect::<std::collections::HashSet<_>>()
            .len()
            < 2
        {
            return Err(BrokerError::InvalidArgument(
                "quorum profile requires two other peers".into(),
            ));
        }
        let dir = root.join("quorum-v1");
        let store = Arc::new(EmbeddedLogStore::open(&dir)?);
        let broker = Self::open_backend(&dir, false, None, Some(Arc::clone(&store)))?;
        for (prefix, handler) in handlers {
            broker.register_control_handler(&prefix, handler)?;
        }
        // The hook needs the broker and the node needs the hook, so the node is attached last.
        let node = Arc::new(
            chaski_log::RaftNode::new(id, peers, store, transport)
                .with_hook(broker.raft_hook())
                .recover(&dir)
                .await?,
        );
        broker.attach_raft(Arc::clone(&node))?;
        Ok((broker, node))
    }

    fn open_backend(
        data_dir: &Path,
        lightweight: bool,
        metadata_dir: Option<&Path>,
        shared_log: Option<Arc<EmbeddedLogStore>>,
    ) -> BrokerResult<Arc<Self>> {
        let (metadata_path, store) = crate::volumes::open(data_dir, metadata_dir)?;
        let meta = Arc::new(store);
        let clustered = shared_log.is_some();
        let log = match shared_log {
            Some(log) => log,
            None => Arc::new(EmbeddedLogStore::open(data_dir)?),
        };
        let streams = meta.list_streams("")?;
        #[cfg(unix)]
        let metadata_identity = {
            use std::os::unix::fs::MetadataExt;
            let stat = metadata_path
                .metadata()
                .map_err(chaski_log::LogError::from)?;
            (stat.dev(), stat.ino())
        };

        log.recover_forks(|stream_id| {
            let found = streams.iter().find(|s| s.stream_id == stream_id)?;
            Some(found.config.id())
        })?;
        let commits = chaski_log::meta::batch::CommitQueue::start(&meta)?;
        let broker = Arc::new_cyclic(|me| Self {
            me: me.clone(),
            started: crate::finish::Started::default(),
            sync_round: Arc::default(),
            audit_acks: std::sync::atomic::AtomicBool::new(false),
            ingress: std::sync::OnceLock::new(),
            adaptive: std::sync::OnceLock::new(),
            writers: std::sync::OnceLock::new(),
            metadata_path,
            #[cfg(unix)]
            metadata_identity,
            readiness: Arc::default(),
            commits,
            lightweight,
            quorum: std::sync::OnceLock::new(),
            replication: replication::Replication::default(),
            log,
            meta,
            publish_locks: std::array::from_fn(|_| Arc::default()),
            receipts_checked: tokio::sync::OnceCell::new(),
            delivery_locks: std::array::from_fn(|_| tokio::sync::Mutex::new(())),
            members: RwLock::default(),
            rr_counter: AtomicU64::new(0),
            notifiers: RwLock::new(HashMap::new()),
            schema_validator: RwLock::new(None),
        });

        if !clustered {
            broker.spawn_background_tasks();
        }
        Ok(broker)
    }

    /// Attaches a pluggable [`SchemaValidator`] for contract-first publish validation.
    pub async fn set_schema_validator(&self, validator: Arc<dyn SchemaValidator>) {
        let mut guard = self.schema_validator.write().await;
        *guard = Some(validator);
    }

    /// Flushes all dirty segment buffers to disk (called on graceful shutdown).
    ///
    /// # Errors
    /// Returns [`BrokerError::Log`] on I/O failure.
    pub async fn flush(&self) -> BrokerResult<()> {
        // Another round may have taken receipts that it has yet to store.
        let round = Arc::clone(&self.sync_round).lock_owned().await;
        let broker = self.shared()?;
        finish(async move {
            let _round = round;
            broker.sync_and_settle().await
        })
        .await
    }

    pub(crate) fn shared(&self) -> BrokerResult<Arc<Self>> {
        self.me
            .upgrade()
            .ok_or_else(|| BrokerError::Log(chaski_log::LogError::Meta("broker is closed".into())))
    }

    fn spawn_background_tasks(self: &Arc<Self>) {
        // 1. Periodic interval fsync task (10ms tick).
        let weak_sync = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(10));
            let mut failing = false;
            let mut tick = 0_u16;
            if let Some(broker) = weak_sync.upgrade()
                && let Err(error) = broker.check_receipts().await
            {
                warn!(%error, "receipt check failed; the next publication retries it");
            }
            loop {
                ticker.tick().await;
                let Some(broker) = weak_sync.upgrade() else {
                    break;
                };
                // A flush does the same work. Waiting for it would keep a stopped broker open.
                let Ok(_round) = broker.sync_round.try_lock() else {
                    continue;
                };
                // Warn once per failure period: at this rate, repeated warnings would fill a disk.
                // Publications queue behind this disk commit, so it is rare. The receipts it covers
                // are the ones a restart compares with the log.
                tick += 1;
                let synced =
                    if tick >= SETTLE_TICKS || broker.commits.unsettled_len() >= MAX_UNSETTLED {
                        tick = 0;
                        broker.sync_and_settle().await
                    } else {
                        broker.log.sync_all_dirty().await.map_err(Into::into)
                    };
                match synced {
                    Ok(()) => failing = false,
                    Err(err) => {
                        if !failing {
                            warn!(error = %err, "interval fsync failed");
                        }
                        failing = true;
                    }
                }
            }
        });

        // 2. Delayed message promoter task (25ms tick).
        let weak_delay = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(25));
            loop {
                ticker.tick().await;
                let Some(broker) = weak_delay.upgrade() else {
                    break;
                };
                if let Err(err) = broker.promote_due_delayed().await {
                    warn!(error = %err, "delayed message promotion failed");
                }
            }
        });

        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(60)).await;
                let Some(broker) = weak.upgrade() else {
                    break;
                };
                if let Err(err) = broker.maintain_streams().await {
                    warn!(error=%err,"stream maintenance failed");
                }
            }
        });
    }

    /// Apply configured retention and key compaction across namespaces.
    ///
    /// # Errors
    /// Returns storage errors.
    pub async fn maintain_streams(&self) -> BrokerResult<()> {
        if self.raft().is_some() {
            return Err(BrokerError::InvalidArgument(
                "quorum log topology is immutable".into(),
            ));
        }

        let mut failure = self.delete_expired_forks().await.err();
        let streams = self.meta.list_streams("")?;
        // A receipt cannot be rebuilt once its event is gone. Retention runs even if this fails,
        // because it frees the space that a full disk needs.
        if streams
            .iter()
            .any(|s| s.config.retention_max_age_ms > 0 || s.config.retention_max_bytes > 0)
            && let Err(e) = self.flush().await
        {
            failure = Some(e);
        }
        for stream in streams {
            let cfg = stream.config;
            let id = cfg.id();
            for p in 0..cfg.partitions {
                if (cfg.retention_max_age_ms > 0 || cfg.retention_max_bytes > 0)
                    && let Err(e) = self
                        .log
                        .enforce_retention(
                            &id,
                            p,
                            now_ns(),
                            cfg.retention_max_age_ms,
                            cfg.retention_max_bytes,
                        )
                        .await
                {
                    failure = Some(e.into());
                }
                if cfg.compaction_enabled
                    && let Err(e) = self.compact_partition(&id, p).await
                {
                    failure = Some(e);
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    /// Compacts one partition after storing its receipts, which cannot be rebuilt without the
    /// events that compaction removes.
    async fn compact_partition(
        &self,
        id: &StreamId,
        partition: u32,
    ) -> BrokerResult<CompactionStats> {
        self.flush().await?;
        Ok(self.log.compact_by_key(id, partition).await?)
    }

    /// Serializes publications of one event ID, once receipts and log are known to agree.
    async fn lock_message(&self, stream: &StreamId, id: &str) -> BrokerResult<OwnedMutexGuard<()>> {
        self.ensure_receipts(stream).await?;
        Ok(self.lock_slot(publish_slot(id)).await)
    }

    pub(crate) async fn lock_slot(&self, slot: usize) -> OwnedMutexGuard<()> {
        Arc::clone(&self.publish_locks[slot]).lock_owned().await
    }

    // --- Stream Admin ---

    /// Creates a new named stream.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] or [`BrokerError::StreamAlreadyExists`].
    pub fn create_stream(&self, config: StreamConfig) -> BrokerResult<StreamSummary> {
        let config = self.checked_config(config)?;
        let meta = self
            .meta
            .create_stream(config, now_ns())
            .map_err(|e| match e {
                chaski_log::LogError::StreamAlreadyExists { namespace, name } => {
                    BrokerError::StreamAlreadyExists { namespace, name }
                }
                other => BrokerError::Log(other),
            })?;

        Ok(StreamSummary {
            meta,
            total_messages: 0,
            total_bytes: 0,
        })
    }

    /// Validates a stream configuration and fills in its defaults.
    pub(crate) fn checked_config(&self, mut config: StreamConfig) -> BrokerResult<StreamConfig> {
        if self.raft().is_some() {
            if config.compaction_enabled
                || config.retention_max_age_ms != 0
                || config.retention_max_bytes != 0
                || config.encrypted
            {
                return Err(BrokerError::InvalidArgument(
                    "quorum streams require an immutable log and shared plaintext envelope format"
                        .into(),
                ));
            }
            config.fsync_policy = chaski_log::FsyncPolicy::Always;
        }
        config.namespace = normalize_namespace(&config.namespace);
        if [&config.name, &config.namespace].iter().any(|part| {
            part.trim().is_empty()
                || matches!(part.as_str(), "." | "..")
                || part.contains(['/', char::from(92), char::from(0)])
        }) {
            return Err(BrokerError::InvalidArgument(
                "namespace and stream must each be a single path component".to_owned(),
            ));
        }
        if config.encrypted && (!config.schemaless || config.compaction_enabled) {
            return Err(BrokerError::InvalidArgument(
                "encrypted streams require schemaless=true and compaction_enabled=false".into(),
            ));
        }
        if config.partitions > 4096 {
            return Err(BrokerError::InvalidArgument(
                "at most 4096 partitions per stream".into(),
            ));
        }
        if config.partitions == 0 {
            config.partitions = 1;
        }
        if config.max_deliveries == 0 {
            config.max_deliveries = 5;
        }
        if config.visibility_timeout_ms == 0 {
            config.visibility_timeout_ms = 30_000;
        }

        Ok(config)
    }

    /// Returns metadata and aggregate statistics for a stream.
    ///
    /// # Errors
    /// Returns [`BrokerError::StreamNotFound`] if the stream does not exist.
    pub async fn get_stream(&self, namespace: &str, name: &str) -> BrokerResult<StreamSummary> {
        let id = StreamId::new(normalize_namespace(namespace), name);
        let meta = self
            .meta
            .get_stream(&id)?
            .ok_or_else(|| BrokerError::StreamNotFound {
                namespace: id.namespace.clone(),
                name: id.name.clone(),
            })?;
        self.build_stream_summary(meta).await
    }

    /// Lists all streams in `namespace` (empty string lists all namespaces).
    ///
    /// # Errors
    /// Returns [`BrokerError::Log`] on storage failure.
    pub async fn list_streams(&self, namespace: &str) -> BrokerResult<Vec<StreamSummary>> {
        let metas = self.meta.list_streams(namespace)?;
        let mut summaries = Vec::with_capacity(metas.len());
        for meta in metas {
            summaries.push(self.build_stream_summary(meta).await?);
        }
        Ok(summaries)
    }

    /// Deletes a stream and its on-disk segments.
    ///
    /// # Errors
    /// Returns [`BrokerError::Log`] on storage failure.
    pub async fn delete_stream(&self, namespace: &str, name: &str) -> BrokerResult<bool> {
        if self.raft().is_some() {
            // The deletion would reach only this member, and recovery would restore the data
            // from the Raft log on its next restart.
            return Err(BrokerError::InvalidArgument(
                "deleting a stream is not supported on a clustered broker".into(),
            ));
        }
        if self.raft().is_some() {
            return Err(BrokerError::InvalidArgument(
                "quorum log topology is immutable".into(),
            ));
        }

        let id = StreamId::new(normalize_namespace(namespace), name);
        let existed = self.meta.delete_stream(&id)?;
        if existed {
            self.log.delete_stream_data(&id).await?;
            let mut map = self.notifiers.write().await;
            map.remove(&id);
        }
        Ok(existed)
    }

    /// Grow a stream. Drain keyed producers first because modulo routing changes.
    ///
    /// # Errors
    /// Rejects missing streams, reductions and counts above 4096.
    pub async fn expand_partitions(
        &self,
        namespace: &str,
        stream: &str,
        partitions: u32,
    ) -> BrokerResult<()> {
        if self.raft().is_some() {
            return Err(BrokerError::InvalidArgument(
                "quorum log topology is immutable".into(),
            ));
        }

        let id = StreamId::new(normalize_namespace(namespace), stream);
        if partitions > 4096 || !self.meta.expand(&id, partitions)? {
            return Err(BrokerError::InvalidArgument(
                "expected an existing stream and a larger partition count up to 4096".into(),
            ));
        }
        self.notify_stream(&id).await;
        Ok(())
    }

    /// Last assigned sequence per partition, including compacted offsets.
    ///
    /// # Errors
    /// Returns metadata and log errors.
    pub async fn end_offsets(
        &self,
        namespace: &str,
        stream: &str,
    ) -> BrokerResult<BTreeMap<u32, u64>> {
        let id = StreamId::new(normalize_namespace(namespace), stream);
        let cfg = self
            .meta
            .get_stream(&id)?
            .ok_or_else(|| BrokerError::StreamNotFound {
                namespace: id.namespace.clone(),
                name: id.name.clone(),
            })?
            .config;
        let mut ends = BTreeMap::new();
        for p in 0..cfg.partitions {
            ends.insert(
                p,
                self.log
                    .partition_stats(&id, p)
                    .await?
                    .next_sequence
                    .saturating_sub(1),
            );
        }
        Ok(ends)
    }

    /// Position an inactive group immediately before its next desired delivery.
    ///
    /// # Errors
    /// Rejects active groups, pending work and invalid partitions.
    pub async fn seek_group(
        &self,
        opts: &SubscriptionOptions,
        partition: u32,
    ) -> BrokerResult<u64> {
        self.ready_leader().await?;
        let id = StreamId::new(normalize_namespace(&opts.namespace), &opts.stream);
        let group = &opts.consumer_group;
        let members = self.members.read().await;
        if group.is_empty()
            || members.contains_key(&(id.clone(), group.clone()))
            || self
                .meta
                .get_stream(&id)?
                .is_none_or(|s| partition >= s.config.partitions)
            || self
                .meta
                .list_in_flight(&id, group)?
                .iter()
                .any(|item| item.partition == partition)
        {
            return Err(BrokerError::InvalidArgument("seek requires an inactive durable group, a valid partition and no pending deliveries".into()));
        }
        let next = self.start_sequence(&id, partition, opts).await?;
        self.group_set_cursor(&id, group, partition, next.saturating_sub(1))
            .await?;
        Ok(next)
    }

    /// Read stream identity without opening partition files.
    ///
    /// # Errors
    /// Returns a storage or missing-stream error.
    pub fn stream_metadata(&self, namespace: &str, name: &str) -> BrokerResult<StreamMetadata> {
        let id = StreamId::new(normalize_namespace(namespace), name);
        self.meta
            .get_stream(&id)?
            .ok_or(BrokerError::StreamNotFound {
                namespace: id.namespace,
                name: id.name,
            })
    }

    /// Runs key compaction across all partitions of a stream.
    ///
    /// # Errors
    /// Returns [`BrokerError::StreamNotFound`] or [`BrokerError::Log`].
    pub async fn compact_stream(
        &self,
        namespace: &str,
        name: &str,
    ) -> BrokerResult<CompactionStats> {
        if self.raft().is_some() {
            return Err(BrokerError::InvalidArgument(
                "quorum log topology is immutable".into(),
            ));
        }

        let id = StreamId::new(normalize_namespace(namespace), name);
        let meta = self
            .meta
            .get_stream(&id)?
            .ok_or_else(|| BrokerError::StreamNotFound {
                namespace: id.namespace.clone(),
                name: id.name.clone(),
            })?;

        let mut total = CompactionStats::default();
        for p in 0..meta.config.partitions {
            let stats = self.compact_partition(&id, p).await?;
            total.records_removed = total.records_removed.saturating_add(stats.records_removed);
            total.bytes_reclaimed = total.bytes_reclaimed.saturating_add(stats.bytes_reclaimed);
        }
        Ok(total)
    }

    pub(crate) async fn build_stream_summary(
        &self,
        meta: StreamMetadata,
    ) -> BrokerResult<StreamSummary> {
        let id = meta.config.id();
        let mut total_messages = 0u64;
        let mut total_bytes = 0u64;
        for p in 0..meta.config.partitions {
            let stats = self.log.partition_stats(&id, p).await?;
            total_messages = total_messages.saturating_add(stats.message_count);
            total_bytes = total_bytes.saturating_add(stats.byte_size);
        }
        Ok(StreamSummary {
            meta,
            total_messages,
            total_bytes,
        })
    }

    // --- Publish ---

    pub(crate) async fn validate_contract(
        &self,
        stream: &StreamMetadata,
        event: &mut CloudEventEnvelope,
    ) -> BrokerResult<()> {
        let StreamId {
            namespace: ns,
            name: stream,
        } = stream.schema_stream();
        let validator = self.schema_validator.read().await.clone();
        let Some(validator) = validator else {
            return Err(BrokerError::SchemaValidation(format!(
                "stream '{ns}/{stream}' requires schema validation, but no schema registry is attached"
            )));
        };
        let validated =
            validator.validate_publish(&ns, &stream, event.schema_id, &event.payload)?;
        event.schema_id = validated.schema_id;
        event.headers.insert(
            "x-chaski-schema-id".to_owned(),
            validated.schema_id.to_string(),
        );
        if !validated.pii_fields.is_empty() {
            event.headers.insert(
                "x-chaski-pii-fields".to_owned(),
                validated.pii_fields.join(","),
            );
        }
        Ok(())
    }

    /// Publishes an event to `(namespace, stream)` with idempotency, partition-key ordering,
    /// and optional delayed delivery.
    ///
    /// # Errors
    /// Returns [`BrokerError::StreamNotFound`] or [`BrokerError::Log`].
    pub async fn publish(
        &self,
        namespace: &str,
        stream: &str,
        event: CloudEventEnvelope,
    ) -> BrokerResult<PublishOutcome> {
        self.publish_admitted(Admission::default(), namespace, stream, event)
            .await
    }

    /// Like [`Self::publish`], for an event that [`Self::admit_publish`] let in. If the caller
    /// leaves once the event is on its way to the log, the publication completes and keeps its
    /// place until then.
    ///
    /// # Errors
    /// Same as [`Self::publish`].
    #[allow(clippy::too_many_lines)]
    pub async fn publish_admitted(
        &self,
        admission: Admission,
        namespace: &str,
        stream: &str,
        mut event: CloudEventEnvelope,
    ) -> BrokerResult<PublishOutcome> {
        self.ready_leader().await?;
        let ns = normalize_namespace(namespace);
        let id = StreamId::new(&ns, stream);
        let meta = self
            .meta
            .get_stream(&id)?
            .ok_or_else(|| BrokerError::StreamNotFound {
                namespace: ns.clone(),
                name: stream.to_owned(),
            })?;

        if meta.config.encrypted {
            crate::sealed::validate(&mut event, &meta.stream_id)?;
        }
        normalize_envelope(&mut event);
        let message_id = event.id.clone();

        // Contract-first broker-side schema validation (unless stream is explicitly schemaless).
        if !meta.config.schemaless {
            self.validate_contract(&meta, &mut event).await?;
        }

        // Idempotent publish check with payload SHA-256 conflict guard.
        let mut guard = Some(self.lock_message(&id, &message_id).await?);
        let payload_sha256 = sha256_hex(&event.payload);
        let known = match self.recent_receipt(&id, &message_id) {
            Some(recent) => Some(recent),
            None => self.find_receipt(&meta, &message_id).await?,
        };
        if let Some(existing) = known {
            if !existing.payload_sha256.is_empty() && existing.payload_sha256 != payload_sha256 {
                return Err(BrokerError::IdempotencyConflict {
                    message_id,
                    expected_sha256: existing.payload_sha256,
                    actual_sha256: payload_sha256,
                });
            }
            return Ok(PublishOutcome {
                message_id,
                partition: existing.partition,
                sequence: existing.sequence,
                timestamp_ns: existing.timestamp_ns,
                deduplicated: true,
            });
        }

        let current_ns = now_ns();
        let record = envelope_to_log_record(&event);

        if self.raft().is_some() && event.deliver_at_ns > current_ns {
            return Err(BrokerError::InvalidArgument(
                "delayed quorum writes are unsupported".into(),
            ));
        }
        // Delayed / scheduled delivery path.
        if event.deliver_at_ns > current_ns {
            let delayed = DelayedRecord {
                id: message_id.clone(),
                namespace: ns,
                stream: stream.to_owned(),
                deliver_at_ns: event.deliver_at_ns,
                key: record.key.to_vec(),
                headers: record.headers.to_vec(),
                payload: record.payload.to_vec(),
                timestamp_ns: record.timestamp_ns,
                ttl_ms: record.ttl_ms,
            };
            let partition = self.select_partition(&event.partition_key, meta.config.partitions);
            self.meta.schedule(
                &delayed,
                Some(&chaski_log::IdempotencyRecord {
                    partition,
                    sequence: 0,
                    timestamp_ns: event.time_ns,
                    payload_sha256,
                }),
            )?;
            return Ok(PublishOutcome {
                message_id,
                partition,
                sequence: 0,
                timestamp_ns: event.time_ns,
                deduplicated: false,
            });
        }

        let partition = self.select_partition(&event.partition_key, meta.config.partitions);
        if self.raft().is_some() {
            // A quorum round can take seconds. Holding the bucket would queue unrelated
            // events behind it. Apply decides repetitions from the log, so the lock is not needed.
            guard.take();
        }
        // In cluster mode the applied entry stores the receipt and wakes subscribers on every node.
        let replicated = self
            .replicate(
                &id,
                &meta,
                partition,
                meta.config.fsync_policy,
                record.clone(),
                &message_id,
                &payload_sha256,
            )
            .await?;
        let (receipt, deduplicated) = if let Some(outcome) = replicated {
            outcome
        } else {
            let bytes = record.key.len() + record.headers.len() + record.payload.len();
            let room = self.started.room(bytes).await;
            let broker = self.shared()?;
            let message_id = message_id.clone();
            let receipt = finish(async move {
                let _held = (admission, guard, room);
                broker
                    .append_new(&id, &meta, partition, record, &message_id, payload_sha256)
                    .await
            })
            .await?;
            (receipt, false)
        };

        Ok(PublishOutcome {
            message_id,
            partition: receipt.partition,
            sequence: receipt.first_sequence,
            timestamp_ns: receipt.timestamp_ns,
            deduplicated,
        })
    }

    /// Write internal audit payloads in chain order, as one batch with one sync policy.
    /// IDs are generated here and never submitted by clients or retried by ID.
    ///
    /// # Errors
    /// Rejects incompatible streams and propagates capacity, disk and consensus errors.
    pub async fn append_security_audit(
        &self,
        entries: Vec<(String, Vec<u8>)>,
        policy: chaski_log::FsyncPolicy,
    ) -> BrokerResult<()> {
        let id = StreamId::new("default", "_sys.audit.security");
        let meta = self
            .meta
            .get_stream(&id)?
            .ok_or_else(|| BrokerError::StreamNotFound {
                namespace: "default".into(),
                name: "_sys.audit.security".into(),
            })?;
        if !meta.config.schemaless
            || meta.config.encrypted
            || meta.config.partitions != 1
            || entries.is_empty()
            || entries.len() > 64
        {
            return Err(BrokerError::InvalidArgument(
                "incompatible security audit stream or batch".into(),
            ));
        }
        let records = entries
            .into_iter()
            .map(|(sender, payload)| {
                let mut event = CloudEventEnvelope {
                    source: "chaski://auth/audit".into(),
                    event_type: "chaski.audit.security".into(),
                    datacontenttype: "application/json".into(),
                    payload: payload.into(),
                    partition_key: "audit-chain".into(),
                    sender,
                    ..CloudEventEnvelope::default()
                };
                normalize_envelope(&mut event);
                envelope_to_log_record(&event)
            })
            .collect();
        if let Some(node) = self.raft() {
            node.propose_append(id.clone(), 0, policy, records).await?;
        } else {
            self.log.append(&id, 0, policy, records).await?;
        }
        self.notify_stream(&id).await;
        Ok(())
    }

    /// Enable bounded durable segment lanes at startup.
    ///
    /// # Errors
    /// Rejects invalid counts, quorum mode and repeated configuration.
    pub fn segment_writers(&self, count: usize) -> BrokerResult<()> {
        if !(1..=16).contains(&count) || self.raft().is_some() {
            return Err(BrokerError::InvalidArgument(
                "expected 1..16 standalone segment lanes".into(),
            ));
        }
        self.writers
            .set(crate::append_queue::Writers::start(&self.log, count)?)
            .map_err(|_| BrokerError::InvalidArgument("segment lanes already configured".into()))
    }

    /// Appends a new event, stores its receipt and wakes subscribers. Run it with [`finish`] and
    /// hold the lock of the event ID meanwhile, or a repeated publication is stored twice.
    async fn append_new(
        &self,
        id: &StreamId,
        meta: &StreamMetadata,
        partition: u32,
        record: chaski_log::LogRecord,
        message_id: &str,
        payload_sha256: String,
    ) -> BrokerResult<chaski_log::AppendReceipt> {
        let receipt = self
            .append_publish(id, partition, meta.config.fsync_policy, record)
            .await?;
        self.commits
            .publish_for(
                id,
                message_id,
                &chaski_log::IdempotencyRecord {
                    partition,
                    sequence: receipt.first_sequence,
                    timestamp_ns: receipt.timestamp_ns,
                    payload_sha256,
                },
                // A standalone log can rebuild the receipt, so only the event needs a sync.
                Some(&meta.stream_id),
            )
            .await?;
        self.notify_stream(id).await;
        Ok(receipt)
    }

    async fn append_publish(
        &self,
        id: &StreamId,
        partition: u32,
        policy: chaski_log::FsyncPolicy,
        record: chaski_log::LogRecord,
    ) -> BrokerResult<chaski_log::AppendReceipt> {
        if matches!(policy, chaski_log::FsyncPolicy::Always)
            && let Some(writers) = self.writers.get()
        {
            return Ok(writers.append(id, partition, record).await?);
        }
        if let Some(node) = self.raft() {
            Ok(node
                .propose_append(
                    id.clone(),
                    partition,
                    chaski_log::FsyncPolicy::Always,
                    vec![record],
                )
                .await?)
        } else {
            Ok(self.log.append(id, partition, policy, vec![record]).await?)
        }
    }

    async fn promote_due_delayed(&self) -> BrokerResult<()> {
        let due = self.meta.due_delayed(now_ns(), 128)?;
        for (key, item) in due {
            let id = StreamId::new(&item.namespace, &item.stream);
            let _guard = self.lock_message(&id, &item.id).await?;
            let Some(meta) = self.meta.get_stream(&id)? else {
                self.meta.finish_delayed(&key)?;
                continue;
            };
            let existing = self.meta.get_idempotency(&id, &item.id)?;
            if existing.as_ref().is_some_and(|r| r.sequence != 0) {
                self.meta.finish_delayed(&key)?;
                continue;
            }
            let key_str = String::from_utf8_lossy(&item.key);
            let partition = existing.map_or_else(
                || self.select_partition(&key_str, meta.config.partitions),
                |r| r.partition,
            );
            let payload_sha256 = sha256_hex(&item.payload);
            let rec = LogRecord {
                key: Bytes::from(item.key),
                headers: Bytes::from(item.headers),
                payload: Bytes::from(item.payload),
                timestamp_ns: now_ns(),
                ttl_ms: item.ttl_ms,
                deliver_at_ns: 0,
            };
            let receipt = self
                .log
                .append(&id, partition, chaski_log::FsyncPolicy::Always, vec![rec])
                .await?;
            let settled = chaski_log::IdempotencyRecord {
                partition,
                sequence: receipt.first_sequence,
                timestamp_ns: receipt.timestamp_ns,
                payload_sha256,
            };
            self.commits
                .publish_for(
                    &id,
                    &item.id,
                    &settled,
                    self.raft().is_none().then_some(meta.stream_id.as_str()),
                )
                .await?;
            self.meta.finish_delayed(&key)?;
            self.notify_stream(&id).await;
            debug!(stream = %id, seq = receipt.first_sequence, "promoted delayed message");
        }
        Ok(())
    }

    fn select_partition(&self, partition_key: &str, partitions: u32) -> u32 {
        if partitions <= 1 {
            return 0;
        }
        if partition_key.is_empty() {
            let n = self.rr_counter.fetch_add(1, Ordering::Relaxed);
            u32::try_from(n % u64::from(partitions)).unwrap_or(0)
        } else {
            let hash = XxHash3_64::oneshot(partition_key.as_bytes());
            u32::try_from(hash % u64::from(partitions)).unwrap_or(0)
        }
    }

    async fn get_notifier(&self, id: &StreamId) -> broadcast::Sender<LiveEvent> {
        {
            let map = self.notifiers.read().await;
            if let Some(tx) = map.get(id) {
                return tx.clone();
            }
        }
        let mut map = self.notifiers.write().await;
        map.entry(id.clone())
            .or_insert_with(|| broadcast::channel(BROADCAST_CAPACITY).0)
            .clone()
    }

    pub(crate) async fn notify_stream(&self, id: &StreamId) {
        let map = self.notifiers.read().await;
        if let Some(tx) = map.get(id) {
            let _ = tx.send(LiveEvent);
        }
    }

    /// Reads up to `limit` historical events from `(namespace, stream)` starting at `from_sequence`
    /// across all partitions, sorted by `(timestamp_ns, sequence)`.
    ///
    /// Returns at most 500 events and does not say if there are more. Use [`Broker::scan_events`]
    /// to read a whole stream.
    ///
    /// # Errors
    /// Returns [`BrokerError::StreamNotFound`] or [`BrokerError::Log`].
    pub async fn read_events(
        &self,
        namespace: &str,
        stream: &str,
        from_sequence: u64,
        limit: usize,
    ) -> BrokerResult<Vec<Delivery>> {
        let ns = normalize_namespace(namespace);
        let id = StreamId::new(&ns, stream);
        let meta = self
            .meta
            .get_stream(&id)?
            .ok_or_else(|| BrokerError::StreamNotFound {
                namespace: ns.clone(),
                name: stream.to_owned(),
            })?;

        let cap = limit.clamp(1, 500);
        let current_ns = now_ns();
        let mut out = Vec::new();

        for p in 0..meta.config.partitions {
            let records = self
                .log
                .read(&id, p, from_sequence.max(1), cap, MAX_READ_BYTES)
                .await?;
            for rec in records {
                if rec.is_expired(current_ns) {
                    continue;
                }
                if let Ok(env) = stored_record_to_envelope(&rec) {
                    out.push(Delivery {
                        delivery_id: format!("hist-{p}-{}", rec.sequence),
                        namespace: ns.clone(),
                        stream: stream.to_owned(),
                        partition: p,
                        sequence: rec.sequence,
                        delivery_attempt: 1,
                        event: Some(env),
                    });
                }
            }
            // Trim after each partition: a stream can have thousands of them.
            out.sort_by_key(|d| {
                (
                    d.event.as_ref().map_or(0, |e| e.time_ns),
                    d.partition,
                    d.sequence,
                )
            });
            let mut bytes = 0;
            let fits = out
                .iter()
                .take(cap)
                .take_while(|d| {
                    let within = bytes < MAX_READ_BYTES;
                    bytes += d.event.as_ref().map_or(0, |e| e.payload.len());
                    within
                })
                .count();
            out.truncate(fits);
        }
        Ok(out)
    }

    // --- Subscribe (Ephemeral & Durable Consumer Groups) ---

    /// Starts a subscription (ephemeral tail/replay or durable consumer group) returning
    /// an [`mpsc::Receiver<Delivery>`]. Dropping the receiver cleanly stops the background pump.
    ///
    /// # Errors
    /// Returns [`BrokerError::StreamNotFound`] if the target stream does not exist.
    pub async fn subscribe(
        self: &Arc<Self>,
        mut opts: SubscriptionOptions,
    ) -> BrokerResult<mpsc::Receiver<Delivery>> {
        self.ready_leader().await?;
        opts.namespace = normalize_namespace(&opts.namespace);
        let id = StreamId::new(&opts.namespace, &opts.stream);
        let meta = self
            .meta
            .get_stream(&id)?
            .ok_or_else(|| BrokerError::StreamNotFound {
                namespace: id.namespace.clone(),
                name: id.name.clone(),
            })?;

        if opts.consumer_id.is_empty() {
            opts.consumer_id = format!("consumer-{}", Uuid::now_v7());
        }
        if self.lightweight {
            opts.max_in_flight = 1;
        } else if opts.max_in_flight == 0 {
            opts.max_in_flight = 64;
        }
        if opts.visibility_timeout_ms == 0 {
            opts.visibility_timeout_ms = meta.config.visibility_timeout_ms;
        }
        if opts.max_deliveries == 0 {
            opts.max_deliveries = meta.config.max_deliveries;
        }

        let (tx, rx) = mpsc::channel(256);
        let broker = Arc::clone(self);
        let partitions = meta.config.partitions;
        let notifier = self.get_notifier(&id).await;
        let mut live_rx = notifier.subscribe();

        tokio::spawn(async move {
            if opts.consumer_group.is_empty() {
                broker
                    .run_ephemeral_subscription(
                        id,
                        partitions,
                        &meta.stream_id,
                        opts,
                        tx,
                        &mut live_rx,
                    )
                    .await;
            } else {
                let key = (id.clone(), opts.consumer_group.clone());
                let member = Uuid::now_v7();
                broker
                    .members
                    .write()
                    .await
                    .entry(key.clone())
                    .or_default()
                    .push(member);
                broker
                    .run_group_subscription(id, member, &meta.stream_id, opts, tx, &mut live_rx)
                    .await;
                let mut map = broker.members.write().await;
                if let Some(members) = map.get_mut(&key) {
                    members.retain(|m| *m != member);
                    if members.is_empty() {
                        map.remove(&key);
                    }
                }
            }
        });

        Ok(rx)
    }

    async fn start_sequence(
        &self,
        id: &StreamId,
        p: u32,
        opts: &SubscriptionOptions,
    ) -> BrokerResult<u64> {
        Ok(match opts.start_position {
            StartPosition::Sequence => opts.start_sequence.max(1),
            StartPosition::Latest => self.log.partition_stats(id, p).await?.next_sequence,
            StartPosition::Timestamp => {
                let end = self.log.partition_stats(id, p).await?.next_sequence;
                self.log
                    .read_by_timestamp(id, p, opts.start_timestamp_ns, 1)
                    .await?
                    .first()
                    .map_or(end, |r| r.sequence)
            }
            _ => 1,
        })
    }

    async fn run_ephemeral_subscription(
        &self,
        id: StreamId,
        mut partitions: u32,
        generation: &str,
        opts: SubscriptionOptions,
        tx: mpsc::Sender<Delivery>,
        live_rx: &mut broadcast::Receiver<LiveEvent>,
    ) {
        let mut next_seq: Vec<u64> = Vec::with_capacity(partitions as usize);
        for p in 0..partitions {
            let Ok(start) = self.start_sequence(&id, p, &opts).await else {
                return;
            };
            next_seq.push(start);
        }

        loop {
            let mut delivered_any = false;
            let Ok(Some(stream)) = self.meta.get_stream(&id) else {
                return;
            };
            if stream.stream_id != generation {
                return;
            }
            partitions = stream.config.partitions;
            next_seq.resize(partitions as usize, 1);
            for p in 0..partitions {
                let from = next_seq[p as usize];
                let Ok(records) = self.log.read(&id, p, from, 64, 4 * 1024 * 1024).await else {
                    return;
                };
                let current_ns = now_ns();
                for rec in records {
                    next_seq[p as usize] = rec.sequence.saturating_add(1);
                    if rec.is_expired(current_ns) {
                        continue;
                    }
                    let Ok(env) = stored_record_to_envelope(&rec) else {
                        continue;
                    };
                    let delivery = Delivery {
                        delivery_id: Uuid::now_v7().to_string(),
                        namespace: id.namespace.clone(),
                        stream: id.name.clone(),
                        partition: p,
                        sequence: rec.sequence,
                        delivery_attempt: 1,
                        event: Some(env),
                    };
                    if tx.send(delivery).await.is_err() {
                        return;
                    }
                    delivered_any = true;
                }
            }

            if delivered_any {
                tokio::task::yield_now().await;
            } else {
                tokio::select! {
                    () = tx.closed() => return,
                    _ = live_rx.recv() => {}
                    () = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
        }
    }

    async fn delivery_guard(
        &self,
        id: &StreamId,
        group: &str,
    ) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        self.raft()?;
        // Groups of the same name on other streams have nothing to wait for.
        let slot = publish_slot(&format!("{id}\0{group}"));
        Some(self.delivery_locks[slot].lock().await)
    }

    // A zero deadline reserves a cursor position and records the number of
    // *previous* handoffs. Even a leader running the old expiration loop will
    // retry this reservation without charging an undelivered attempt.
    fn initial_deadline(&self, visibility: i64) -> i64 {
        if self.raft().is_some() {
            0
        } else {
            now_ns().saturating_add(visibility)
        }
    }

    async fn handoff(
        &self,
        id: &StreamId,
        group: &str,
        lease: &InFlightRecord,
        visibility: i64,
        tx: &mpsc::Sender<Delivery>,
        event: CloudEventEnvelope,
    ) -> bool {
        if self.require_leader().is_err() {
            return false;
        }
        let attempt = if lease.visible_at_ns == 0 {
            lease.attempt.saturating_add(1)
        } else {
            lease.attempt
        };
        let delivery = Delivery {
            delivery_id: lease.delivery_id.clone(),
            namespace: id.namespace.clone(),
            stream: id.name.clone(),
            partition: lease.partition,
            sequence: lease.sequence,
            delivery_attempt: attempt,
            event: Some(event),
        };
        if tx.send(delivery).await.is_err() {
            return false;
        }
        if lease.visible_at_ns == 0 {
            // The channel accepted the record. Replicate the same absolute
            // deadline on every member, preserving the ID the client will ACK.
            let mut active = lease.clone();
            active.attempt = attempt;
            active.visible_at_ns = now_ns().saturating_add(visibility);
            return matches!(self.group_renew(id, group, lease, &active).await, Ok(true));
        }
        true
    }

    #[allow(clippy::too_many_lines)]
    async fn run_group_subscription(
        &self,
        id: StreamId,
        member: Uuid,
        generation: &str,
        opts: SubscriptionOptions,
        tx: mpsc::Sender<Delivery>,
        live_rx: &mut broadcast::Receiver<LiveEvent>,
    ) {
        let group = opts.consumer_group.clone();
        let vis_ns =
            i64::try_from(opts.visibility_timeout_ms.saturating_mul(1_000_000)).unwrap_or(i64::MAX);

        loop {
            if tx.is_closed() {
                return;
            }
            // Only the leader hands out records. A follower ends the stream and the client reconnects.
            if self.require_leader().is_err() {
                return;
            }
            let Ok(Some(stream)) = self.meta.get_stream(&id) else {
                return;
            };
            if stream.stream_id != generation {
                return;
            }
            let partitions = stream.config.partitions;
            let key = (id.clone(), group.clone());
            let (rank, count) = {
                let members = self.members.read().await;
                let Some(list) = members.get(&key) else {
                    return;
                };
                let Some(rank) = list.iter().position(|m| *m == member) else {
                    return;
                };
                (rank, list.len())
            };
            let owns = |p: u32| p as usize % count == rank;
            let mut delivered_any = false;
            let current_ns = now_ns();

            // 1. Check expired in-flight deliveries for redelivery or DLQ.
            if let Ok(in_flight) = self.meta.list_in_flight(&id, &group) {
                for mut item in in_flight {
                    if !owns(item.partition) || item.visible_at_ns > current_ns {
                        continue;
                    }
                    let Ok(records) = self
                        .log
                        .read(&id, item.partition, item.sequence, 1, usize::MAX)
                        .await
                    else {
                        continue;
                    };
                    let Some(rec) = records
                        .first()
                        .filter(|r| r.sequence == item.sequence && !r.is_expired(current_ns))
                    else {
                        warn!(stream=%id,partition=item.partition,sequence=item.sequence,"pending record expired or compacted");
                        let _ = self.group_remove(&id, &group, &item.delivery_id).await;
                        continue;
                    };
                    if item.visible_at_ns != 0 && item.attempt >= opts.max_deliveries {
                        let _guard = self.delivery_guard(&id, &group).await;
                        // An ACK may have committed while we waited for the guard.
                        if self.raft().is_some()
                            && !self
                                .meta
                                .list_in_flight(&id, &group)
                                .is_ok_and(|leases| leases.contains(&item))
                        {
                            continue;
                        }
                        if self
                            .send_to_dlq(&id, &group, rec, "max_deliveries exceeded")
                            .await
                            .is_ok()
                        {
                            let _ = self.group_remove(&id, &group, &item.delivery_id).await;
                        }
                        continue;
                    }
                    // Do not hold a group lock while waiting for channel capacity.
                    // This subscription is the sole sender.
                    if tx.capacity() == 0 && tx.reserve().await.is_err() {
                        return;
                    }
                    let _guard = self.delivery_guard(&id, &group).await;
                    if let Ok(env) = stored_record_to_envelope(rec) {
                        let old = item.clone();
                        item.delivery_id = Uuid::now_v7().to_string();
                        if self.raft().is_none() {
                            item.attempt = item.attempt.saturating_add(1);
                        }
                        item.consumer_id.clone_from(&opts.consumer_id);
                        item.visible_at_ns = self.initial_deadline(vis_ns);
                        if !matches!(self.group_renew(&id, &group, &old, &item).await, Ok(true)) {
                            continue;
                        }

                        if !self.handoff(&id, &group, &item, vis_ns, &tx, env).await {
                            return;
                        }
                        delivered_any = true;
                    }
                }
            }

            // 2. Dispatch new records if below max_in_flight.
            let Ok(pending) = self.meta.list_in_flight(&id, &group) else {
                return;
            };
            let current_in_flight = pending.iter().filter(|l| owns(l.partition)).count();
            if current_in_flight < opts.max_in_flight as usize {
                let budget = (opts.max_in_flight as usize).saturating_sub(current_in_flight);
                let mut dispatched = 0usize;

                for p in 0..partitions {
                    if dispatched >= budget {
                        break;
                    }
                    if !owns(p) {
                        continue;
                    }
                    let mut cursor = match self.meta.get_cursor(&id, &group, p) {
                        Ok(Some(c)) => c,
                        Ok(None) => {
                            let Ok(start) = self.start_sequence(&id, p, &opts).await else {
                                return;
                            };
                            let initial = start.saturating_sub(1);
                            if !matches!(
                                self.group_advance(&id, &group, p, None, initial).await,
                                Ok(true)
                            ) {
                                continue;
                            }
                            initial
                        }
                        Err(_) => return,
                    };

                    let from_seq = cursor.saturating_add(1);
                    // Snapshot the tail before reading so a concurrent append is never skipped.
                    let Ok(stats) = self.log.partition_stats(&id, p).await else {
                        return;
                    };
                    if from_seq >= stats.next_sequence {
                        continue;
                    }
                    let remaining = budget.saturating_sub(dispatched);
                    let Ok(records) = self
                        .log
                        .read(&id, p, from_seq, remaining, 4 * 1024 * 1024)
                        .await
                    else {
                        return;
                    };

                    if records.is_empty() && stats.message_count == 0 {
                        let _ = self
                            .group_advance(
                                &id,
                                &group,
                                p,
                                Some(cursor),
                                stats.next_sequence.saturating_sub(1),
                            )
                            .await;
                    }
                    for rec in records {
                        if rec.is_expired(current_ns) {
                            if !matches!(
                                self.group_advance(&id, &group, p, Some(cursor), rec.sequence)
                                    .await,
                                Ok(true)
                            ) {
                                break;
                            }
                            cursor = rec.sequence;
                            delivered_any = true;
                            continue;
                        }
                        let Ok(env) = stored_record_to_envelope(&rec) else {
                            return;
                        };
                        if tx.capacity() == 0 && tx.reserve().await.is_err() {
                            return;
                        }
                        let _guard = self.delivery_guard(&id, &group).await;
                        let lease = InFlightRecord {
                            delivery_id: Uuid::now_v7().to_string(),
                            partition: p,
                            sequence: rec.sequence,
                            consumer_id: opts.consumer_id.clone(),
                            attempt: u32::from(self.raft().is_none()),
                            visible_at_ns: self.initial_deadline(vis_ns),
                        };
                        if !matches!(
                            self.group_dispatch(&id, &group, cursor, &lease).await,
                            Ok(true)
                        ) {
                            break;
                        }
                        cursor = rec.sequence;

                        if !self.handoff(&id, &group, &lease, vis_ns, &tx, env).await {
                            return;
                        }
                        dispatched += 1;
                        delivered_any = true;
                    }
                }
            }

            if delivered_any {
                tokio::task::yield_now().await;
            } else {
                tokio::select! {
                    () = tx.closed() => return,
                    _ = live_rx.recv() => {}
                    () = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
        }
    }

    // --- Ack / Nack / Consumer Groups ---

    /// Queue an ACK for durable commit alongside concurrent operations.
    ///
    /// # Errors
    /// Returns a metadata error if the transaction fails.
    pub async fn ack_async(
        &self,
        namespace: &str,
        stream: &str,
        group: &str,
        delivery_id: &str,
    ) -> BrokerResult<bool> {
        let _ack = chaski_log::timing::ACK.start();
        let id = StreamId::new(normalize_namespace(namespace), stream);
        let _guard = self.delivery_guard(&id, group).await;
        self.ready_leader().await?;
        let receipt_at_ns = self.audit_acks.load(Ordering::Acquire).then(now_ns);
        let removed = self
            .group_ack(&id, group, delivery_id, receipt_at_ns)
            .await?;
        if removed && self.lightweight {
            self.notify_stream(&id).await;
        }
        Ok(removed)
    }

    /// Acknowledges an in-flight delivery for a consumer group.
    ///
    /// # Errors
    /// Returns [`BrokerError::Log`] on metadata failure.
    pub fn ack(
        &self,
        namespace: &str,
        stream: &str,
        group: &str,
        delivery_id: &str,
    ) -> BrokerResult<bool> {
        let _ack = chaski_log::timing::ACK.start();
        if self.raft().is_some() {
            return Err(BrokerError::InvalidArgument(
                "a clustered broker acknowledges through ack_async".into(),
            ));
        }
        let id = StreamId::new(normalize_namespace(namespace), stream);
        let removed = if self.audit_acks.load(Ordering::Acquire) {
            self.meta
                .ack_with_receipt(&id, group, delivery_id, now_ns())?
        } else {
            self.meta
                .remove_in_flight(&id, group, delivery_id)?
                .is_some()
        };
        if removed
            && self.lightweight
            && let Ok(map) = self.notifiers.try_read()
            && let Some(tx) = map.get(&id)
        {
            let _ = tx.send(LiveEvent);
        }
        Ok(removed)
    }

    /// Negatively acknowledges an in-flight delivery, scheduling exponential-backoff
    /// redelivery or routing to `<stream>.dlq` once `max_deliveries` is reached.
    ///
    /// # Errors
    /// Returns [`BrokerError::StreamNotFound`], [`BrokerError::DeliveryNotFound`], or [`BrokerError::Log`].
    pub async fn nack(
        &self,
        namespace: &str,
        stream: &str,
        group: &str,
        delivery_id: &str,
        reason: &str,
        retry_delay_ms: u64,
    ) -> BrokerResult<NackOutcome> {
        let id = StreamId::new(normalize_namespace(namespace), stream);
        let _guard = self.delivery_guard(&id, group).await;
        self.ready_leader().await?;
        let meta = self
            .meta
            .get_stream(&id)?
            .ok_or_else(|| BrokerError::StreamNotFound {
                namespace: id.namespace.clone(),
                name: id.name.clone(),
            })?;

        let Some(mut item) = self
            .meta
            .list_in_flight(&id, group)?
            .into_iter()
            .find(|l| l.delivery_id == delivery_id)
        else {
            return Err(BrokerError::DeliveryNotFound(delivery_id.to_owned()));
        };

        if item.attempt >= meta.config.max_deliveries {
            let records = self
                .log
                .read(&id, item.partition, item.sequence, 1, usize::MAX)
                .await?;
            let rec = records
                .first()
                .filter(|r| r.sequence == item.sequence)
                .ok_or_else(|| BrokerError::DeliveryNotFound(delivery_id.to_owned()))?;
            self.send_to_dlq(&id, group, rec, reason).await?;
            self.group_remove(&id, group, delivery_id).await?;
            return Ok(NackOutcome {
                requeued: false,
                dead_lettered: true,
            });
        }

        // Exponential backoff: default 100ms * 2^(attempt-1), capped at 60s.
        let delay_ms = if retry_delay_ms > 0 {
            retry_delay_ms
        } else {
            let exp = 1u64
                .checked_shl(item.attempt.saturating_sub(1).min(10))
                .unwrap_or(1024);
            100u64.saturating_mul(exp).min(60_000)
        };
        let backoff_ns = i64::try_from(delay_ms.saturating_mul(1_000_000)).unwrap_or(i64::MAX);
        let old = item.clone();
        item.delivery_id = Uuid::now_v7().to_string();
        item.visible_at_ns = now_ns().saturating_add(backoff_ns);
        if !self.group_renew(&id, group, &old, &item).await? {
            return Err(BrokerError::DeliveryNotFound(delivery_id.to_owned()));
        }

        Ok(NackOutcome {
            requeued: true,
            dead_lettered: false,
        })
    }

    async fn send_to_dlq(
        &self,
        source_stream: &StreamId,
        group: &str,
        rec: &StoredRecord,
        reason: &str,
    ) -> BrokerResult<()> {
        let dlq_name = format!("{}.dlq", source_stream.name);
        let dlq_id = StreamId::new(&source_stream.namespace, &dlq_name);
        if self.meta.get_stream(&dlq_id)?.is_none() {
            let mut cfg = StreamConfig::new(&source_stream.namespace, &dlq_name);
            cfg.schemaless = true;
            cfg.fsync_policy = chaski_log::FsyncPolicy::Always;
            let _ = self.create_stream(cfg);
        }

        let mut env = stored_record_to_envelope(rec)?;
        // Preserve workflow lineage and make a repeated DLQ transfer idempotent.
        if env.correlation_id.is_empty() {
            env.correlation_id.clone_from(&env.id);
        }
        env.causation_id.clone_from(&env.id);
        env.headers
            .insert("x-chaski-dlq-original-id".to_owned(), env.id.clone());
        env.headers.insert(
            "x-chaski-dlq-source-stream".to_owned(),
            source_stream.name.clone(),
        );
        env.headers
            .insert("x-chaski-dlq-group".to_owned(), group.to_owned());
        env.headers
            .insert("x-chaski-dlq-reason".to_owned(), reason.to_owned());
        env.id = sha256_hex(format!("{}:{group}:{}", group.len(), env.id).as_bytes());
        env.ttl_ms = 0;
        env.deliver_at_ns = 0;

        let _ = self
            .publish(&source_stream.namespace, &dlq_name, env)
            .await?;
        Ok(())
    }

    /// Lists the unacknowledged deliveries of a consumer group, ordered by delivery ID.
    ///
    /// # Errors
    /// Returns [`BrokerError::Log`] on metadata failure.
    pub fn list_group_in_flight(
        &self,
        namespace: &str,
        stream: &str,
        group: &str,
    ) -> BrokerResult<Vec<chaski_log::InFlightRecord>> {
        let id = StreamId::new(normalize_namespace(namespace), stream);
        Ok(self.meta.list_in_flight(&id, group)?)
    }

    /// Returns cursor and in-flight information for a consumer group.
    ///
    /// # Errors
    /// Returns [`BrokerError::Log`] on metadata failure.
    pub fn get_consumer_group(
        &self,
        namespace: &str,
        stream: &str,
        group: &str,
    ) -> BrokerResult<ConsumerGroupSummary> {
        let ns = normalize_namespace(namespace);
        let id = StreamId::new(&ns, stream);
        let all = self.meta.list_consumer_group_cursors(&id)?;
        let mut committed_offsets = all.get(group).cloned().unwrap_or_default();
        let pending = self.meta.list_in_flight(&id, group)?;
        let in_flight_count = pending.len() as u64;
        for item in pending {
            if let Some(offset) = committed_offsets.get_mut(&item.partition) {
                *offset = (*offset).min(item.sequence.saturating_sub(1));
            }
        }
        Ok(ConsumerGroupSummary {
            namespace: ns,
            stream: stream.to_owned(),
            group: group.to_owned(),
            committed_offsets,
            in_flight_count,
        })
    }

    /// Lists all consumer groups registered on a stream.
    ///
    /// # Errors
    /// Returns [`BrokerError::Log`] on metadata failure.
    pub fn list_consumer_groups(
        &self,
        namespace: &str,
        stream: &str,
    ) -> BrokerResult<Vec<ConsumerGroupSummary>> {
        let ns = normalize_namespace(namespace);
        let id = StreamId::new(&ns, stream);
        let all = self.meta.list_consumer_group_cursors(&id)?;
        let mut results = Vec::with_capacity(all.len());
        for (group, mut committed_offsets) in all {
            let pending = self.meta.list_in_flight(&id, &group)?;
            let in_flight_count = pending.len() as u64;
            for item in pending {
                if let Some(offset) = committed_offsets.get_mut(&item.partition) {
                    *offset = (*offset).min(item.sequence.saturating_sub(1));
                }
            }
            results.push(ConsumerGroupSummary {
                namespace: ns.clone(),
                stream: stream.to_owned(),
                group,
                committed_offsets,
                in_flight_count,
            });
        }
        Ok(results)
    }

    /// Resets a consumer group's cursor for `partition` to `sequence`.
    ///
    /// # Errors
    /// Returns [`BrokerError::Log`] on metadata failure.
    pub async fn reset_cursor(
        &self,
        namespace: &str,
        stream: &str,
        group: &str,
        partition: u32,
        sequence: u64,
    ) -> BrokerResult<()> {
        self.ready_leader().await?;
        let id = StreamId::new(normalize_namespace(namespace), stream);
        let members = self
            .members
            .try_read()
            .map_err(|_| BrokerError::InvalidArgument("group membership changing".into()))?;
        if members.contains_key(&(id.clone(), group.to_owned()))
            || group.is_empty()
            || self
                .meta
                .get_stream(&id)?
                .is_none_or(|s| partition >= s.config.partitions)
            || self
                .meta
                .list_in_flight(&id, group)?
                .iter()
                .any(|item| item.partition == partition)
        {
            return Err(BrokerError::InvalidArgument(
                "reset requires an inactive durable group and no pending deliveries".into(),
            ));
        }
        self.group_set_cursor(&id, group, partition, sequence).await
    }

    // --- Request-Reply & Streaming Replies ---

    /// Executes a synchronous request-reply on top of the event log.
    ///
    /// Creates an ephemeral reply stream `_reply.<correlation_id>`, publishes the
    /// request with `reply_to` and `correlation_id`, awaits the first matching reply
    /// up to `timeout_ms`, and cleans up the ephemeral reply stream.
    ///
    /// # Errors
    /// Returns [`BrokerError::Timeout`] if no reply arrives within `timeout_ms`.
    pub async fn request(
        self: &Arc<Self>,
        namespace: &str,
        stream: &str,
        mut event: CloudEventEnvelope,
        timeout_ms: u64,
    ) -> BrokerResult<CloudEventEnvelope> {
        let ns = normalize_namespace(namespace);
        normalize_envelope(&mut event);
        if event.correlation_id.is_empty() {
            event.correlation_id = Uuid::now_v7().to_string();
        }
        let corr_id = event.correlation_id.clone();
        let reply_stream = format!("_reply.{corr_id}");
        event.reply_to.clone_from(&reply_stream);

        let mut reply_cfg = StreamConfig::new(&ns, &reply_stream);
        reply_cfg.schemaless = true;
        reply_cfg.fsync_policy = chaski_log::FsyncPolicy::Os;
        let _ = self.create_stream(reply_cfg)?;

        let mut rx = self
            .subscribe(SubscriptionOptions {
                namespace: ns.clone(),
                stream: reply_stream.clone(),
                consumer_group: String::new(),
                consumer_id: format!("req-{corr_id}"),
                start_position: StartPosition::Earliest,
                start_sequence: 1,
                start_timestamp_ns: 0,
                max_in_flight: 1,
                visibility_timeout_ms: 0,
                max_deliveries: 1,
            })
            .await?;

        self.publish(&ns, stream, event).await?;

        let timeout = Duration::from_millis(if timeout_ms == 0 { 10_000 } else { timeout_ms });
        let result = tokio::time::timeout(timeout, async {
            while let Some(delivery) = rx.recv().await {
                if let Some(reply_env) = delivery.event
                    && (reply_env.correlation_id.is_empty() || reply_env.correlation_id == corr_id)
                {
                    return Some(reply_env);
                }
            }
            None
        })
        .await;

        drop(rx);
        let _ = self.delete_stream(&ns, &reply_stream).await;

        match result {
            Ok(Some(reply)) => Ok(reply),
            _ => Err(BrokerError::Timeout(
                timeout.as_millis().try_into().unwrap_or(u64::MAX),
            )),
        }
    }

    /// Executes a streaming request-reply on top of the event log.
    ///
    /// Replies are streamed until a reply carries header `x-chaski-final = "true"`
    /// or `timeout_ms` elapses.
    ///
    /// # Errors
    /// Returns [`BrokerError`] if stream setup or publish fails.
    pub async fn request_stream(
        self: &Arc<Self>,
        namespace: &str,
        stream: &str,
        mut event: CloudEventEnvelope,
        timeout_ms: u64,
    ) -> BrokerResult<mpsc::Receiver<(CloudEventEnvelope, bool)>> {
        let ns = normalize_namespace(namespace);
        normalize_envelope(&mut event);
        if event.correlation_id.is_empty() {
            event.correlation_id = Uuid::now_v7().to_string();
        }
        let corr_id = event.correlation_id.clone();
        let reply_stream = format!("_reply.{corr_id}");
        event.reply_to.clone_from(&reply_stream);

        let mut reply_cfg = StreamConfig::new(&ns, &reply_stream);
        reply_cfg.schemaless = true;
        reply_cfg.fsync_policy = chaski_log::FsyncPolicy::Os;
        let _ = self.create_stream(reply_cfg)?;

        let mut sub_rx = self
            .subscribe(SubscriptionOptions {
                namespace: ns.clone(),
                stream: reply_stream.clone(),
                consumer_group: String::new(),
                consumer_id: format!("reqstream-{corr_id}"),
                start_position: StartPosition::Earliest,
                start_sequence: 1,
                start_timestamp_ns: 0,
                max_in_flight: 16,
                visibility_timeout_ms: 0,
                max_deliveries: 1,
            })
            .await?;

        self.publish(&ns, stream, event).await?;

        let (out_tx, out_rx) = mpsc::channel(64);
        let broker = Arc::clone(self);
        let timeout = Duration::from_millis(if timeout_ms == 0 { 30_000 } else { timeout_ms });

        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + timeout;
            loop {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(remaining, sub_rx.recv()).await {
                    Ok(Some(delivery)) => {
                        if let Some(reply_env) = delivery.event {
                            let is_final = reply_env
                                .headers
                                .get("x-chaski-final")
                                .is_some_and(|v| v == "true");
                            if out_tx.send((reply_env, is_final)).await.is_err() || is_final {
                                break;
                            }
                        }
                    }
                    _ => break,
                }
            }
            drop(sub_rx);
            let _ = broker.delete_stream(&ns, &reply_stream).await;
        });

        Ok(out_rx)
    }
}

/// SHA-256 of `data` as lowercase hexadecimal digits.
#[must_use]
pub fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

impl Broker {
    /// Configure the shared HTTP and gRPC publish capacity before accepting traffic.
    ///
    /// # Errors
    /// Fails for invalid limits or repeated configuration.
    pub fn limit_ingress(&self, limit: usize) -> BrokerResult<()> {
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&limit) {
            return Err(BrokerError::InvalidArgument(
                "invalid publish capacity".into(),
            ));
        }
        self.ingress
            .set(Arc::new(tokio::sync::Semaphore::new(limit)))
            .map_err(|_| BrokerError::InvalidArgument("publish capacity already configured".into()))
    }

    /// Reserve external write capacity without queuing behind stalled disk I/O.
    /// No limit is applied to internal work or acknowledgements.
    ///
    /// # Errors
    /// Returns immediately if all configured slots are occupied.
    pub fn try_ingress(
        &self,
    ) -> Result<Option<tokio::sync::OwnedSemaphorePermit>, tokio::sync::TryAcquireError> {
        self.ingress
            .get()
            .map(|slots| Arc::clone(slots).try_acquire_owned())
            .transpose()
    }
}

impl Broker {
    /// Enable durable consumer ACK receipts before starting listeners.
    ///
    /// # Errors
    /// Returns a storage error if the receipt index cannot be initialized.
    pub fn enable_ack_audit(&self) -> BrokerResult<()> {
        self.meta.prepare_ack_index()?;
        self.audit_acks.store(true, Ordering::Release);
        Ok(())
    }

    /// Read the first confirmed ACK for this stream incarnation and group.
    ///
    /// # Errors
    /// Rejects queries when auditing is disabled or storage fails.
    pub fn ack_receipt(
        &self,
        id: &str,
        group: &str,
        partition: u32,
        sequence: u64,
    ) -> BrokerResult<Option<serde_json::Value>> {
        if !self.audit_acks.load(Ordering::Acquire) {
            return Err(BrokerError::InvalidArgument("ACK audit disabled".into()));
        }
        Ok(self.meta.ack_receipt(id, group, partition, sequence)?)
    }
}

impl Broker {
    /// Enable adaptive admission on top of an already configured hard limit before startup.
    ///
    /// # Errors
    /// Rejects missing capacity, zero targets or duplicate configuration.
    pub fn adapt_ingress(&self, target: Duration) -> BrokerResult<()> {
        let max = self
            .ingress
            .get()
            .map_or(0, |slots| slots.available_permits());
        if max == 0 || target.is_zero() {
            return Err(BrokerError::InvalidArgument(
                "adaptive admission requires capacity and positive target".into(),
            ));
        }
        self.adaptive
            .set(Arc::new(std::sync::Mutex::new(
                crate::pressure::Window::new(max, target),
            )))
            .map_err(|_| {
                BrokerError::InvalidArgument("adaptive admission already configured".into())
            })
    }

    /// Choose writer queue time as the admission signal and optional commit delay.
    ///
    /// # Errors
    /// Rejects out-of-range delays or a missing hard limit.
    pub fn tune_writer(&self, queue_us: Option<u64>, linger_us: u64) -> BrokerResult<()> {
        if linger_us > 1000 || queue_us == Some(0) || queue_us.is_some_and(|v| v <= linger_us) {
            return Err(BrokerError::InvalidArgument(
                "require 0..1000 us linger below queue budget".into(),
            ));
        }
        let feedback = self.commits.feedback();
        if let Some(us) = queue_us {
            self.adapt_ingress(Duration::from_micros(us))?;
            feedback.set_target(us);
            if let Some(w) = self.adaptive.get() {
                w.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .queue = Some(Arc::clone(&feedback));
            }
        }
        feedback.set_linger(linger_us);
        if let Some(writers) = self.writers.get() {
            writers.set_linger_us(linger_us);
        }
        Ok(())
    }

    /// Current adaptive concurrency and total refusals.
    #[must_use]
    pub fn admission_metrics(&self) -> Option<(usize, u64)> {
        self.adaptive.get().map(|m| {
            let w = m.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            (w.limit, w.refused)
        })
    }

    /// Acquire external publish capacity with optional feedback control.
    ///
    /// # Errors
    /// Refuses excess publishers before append.
    pub async fn admit_publish(&self) -> Result<Admission, tokio::sync::TryAcquireError> {
        let fixed = self.try_ingress().inspect_err(|_| {
            if let Some(state) = self.adaptive.get() {
                let mut w = state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                w.refused = w.refused.saturating_add(1);
            }
        })?;
        let mut guard = if let Some(state) = self.adaptive.get() {
            crate::pressure::reserve(state).await?
        } else {
            Admission::default()
        };
        guard.fixed = fixed;
        Ok(guard)
    }
}

impl Broker {
    /// Start a single background scanner for explicitly time-limited ACK evidence.
    ///
    /// # Errors
    /// Requires enabled ACK logging and a positive duration representable in nanoseconds.
    pub fn start_ack_retention(&self, retention: Duration) -> BrokerResult<()> {
        let age = i64::try_from(retention.as_nanos())
            .map_err(|_| BrokerError::InvalidArgument("ACK retention too large".into()))?;
        if age == 0 || !self.audit_acks.load(Ordering::Acquire) {
            return Err(BrokerError::InvalidArgument(
                "positive retention requires CHASKI_AUDIT_ACKS=true".into(),
            ));
        }
        let weak = Arc::downgrade(&self.meta);
        tokio::spawn(async move {
            let mut cursor = None;
            loop {
                let pause = if cursor.is_some() {
                    Duration::from_millis(50)
                } else {
                    retention.min(Duration::from_secs(60))
                };
                tokio::time::sleep(pause).await;
                let Some(store) = weak.upgrade() else { break };
                let result = tokio::task::spawn_blocking(move || {
                    store.expire_ack_page(now_ns().saturating_sub(age), cursor.as_deref())
                })
                .await;
                match result {
                    Ok(Ok(next)) => cursor = next,
                    err => {
                        warn!(?err, "ACK retention scan failed");
                        cursor = None;
                    }
                }
            }
        });
        Ok(())
    }
}
