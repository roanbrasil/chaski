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
use tokio::sync::{RwLock, broadcast, mpsc};
use tracing::{debug, warn};
use twox_hash::XxHash3_64;
use uuid::Uuid;

use crate::envelope::{
    envelope_to_log_record, normalize_envelope, normalize_namespace, now_ns,
    stored_record_to_envelope,
};
use crate::error::{BrokerError, BrokerResult};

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
    log: Arc<EmbeddedLogStore>,
    meta: Arc<MetaStore>,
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

impl Broker {
    /// Opens a [`Broker`] rooted at `data_dir` and spawns background maintenance tasks
    /// (group-commit interval fsync and delayed message promotion).
    ///
    /// # Errors
    /// Returns [`BrokerError::Log`] if storage initialization fails.
    pub fn open(data_dir: impl AsRef<Path>) -> BrokerResult<Arc<Self>> {
        let log = Arc::new(EmbeddedLogStore::open(&data_dir)?);
        let meta = Arc::new(MetaStore::open(&data_dir.as_ref().join("meta.redb"))?);

        let broker = Arc::new(Self {
            log,
            meta,
            rr_counter: AtomicU64::new(0),
            notifiers: RwLock::new(HashMap::new()),
            schema_validator: RwLock::new(None),
        });

        broker.spawn_background_tasks();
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
        self.log.sync_all_dirty().await?;
        Ok(())
    }

    fn spawn_background_tasks(self: &Arc<Self>) {
        // 1. Periodic interval fsync task (10ms tick).
        let weak_sync = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(10));
            loop {
                ticker.tick().await;
                let Some(broker) = weak_sync.upgrade() else {
                    break;
                };
                if let Err(err) = broker.log.sync_all_dirty().await {
                    warn!(error = %err, "interval fsync failed");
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
    }

    // --- Stream Admin ---

    /// Creates a new named stream.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] or [`BrokerError::StreamAlreadyExists`].
    pub fn create_stream(&self, mut config: StreamConfig) -> BrokerResult<StreamSummary> {
        config.namespace = normalize_namespace(&config.namespace);
        if config.name.trim().is_empty() {
            return Err(BrokerError::InvalidArgument(
                "stream name cannot be empty".to_owned(),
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
        let id = StreamId::new(normalize_namespace(namespace), name);
        let existed = self.meta.delete_stream(&id)?;
        if existed {
            self.log.delete_stream_data(&id).await?;
            let mut map = self.notifiers.write().await;
            map.remove(&id);
        }
        Ok(existed)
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
            let stats = self.log.compact_by_key(&id, p).await?;
            total.records_removed = total.records_removed.saturating_add(stats.records_removed);
            total.bytes_reclaimed = total.bytes_reclaimed.saturating_add(stats.bytes_reclaimed);
        }
        Ok(total)
    }

    async fn build_stream_summary(&self, meta: StreamMetadata) -> BrokerResult<StreamSummary> {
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

    /// Publishes an event to `(namespace, stream)` with idempotency, partition-key ordering,
    /// and optional delayed delivery.
    ///
    /// # Errors
    /// Returns [`BrokerError::StreamNotFound`] or [`BrokerError::Log`].
    pub async fn publish(
        &self,
        namespace: &str,
        stream: &str,
        mut event: CloudEventEnvelope,
    ) -> BrokerResult<PublishOutcome> {
        let ns = normalize_namespace(namespace);
        let id = StreamId::new(&ns, stream);
        let meta = self
            .meta
            .get_stream(&id)?
            .ok_or_else(|| BrokerError::StreamNotFound {
                namespace: ns.clone(),
                name: stream.to_owned(),
            })?;

        normalize_envelope(&mut event);
        let message_id = event.id.clone();

        // Contract-first broker-side schema validation (unless stream is explicitly schemaless).
        if !meta.config.schemaless {
            let validator = self.schema_validator.read().await.clone();
            let Some(validator) = validator else {
                return Err(BrokerError::SchemaValidation(format!(
                    "stream '{ns}/{stream}' requires schema validation, but no schema registry is attached"
                )));
            };
            let validated =
                validator.validate_publish(&ns, stream, event.schema_id, &event.payload)?;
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
        }

        // Idempotent publish check with payload SHA-256 conflict guard.
        let payload_sha256 = sha256_hex(&event.payload);
        if let Some(existing) = self.meta.get_idempotency(&id, &message_id)? {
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
            self.meta.put_delayed(&delayed)?;
            return Ok(PublishOutcome {
                message_id,
                partition: self.select_partition(&event.partition_key, meta.config.partitions),
                sequence: 0,
                timestamp_ns: event.time_ns,
                deduplicated: false,
            });
        }

        let partition = self.select_partition(&event.partition_key, meta.config.partitions);
        let receipt = self
            .log
            .append(&id, partition, meta.config.fsync_policy, vec![record])
            .await?;

        self.meta.put_idempotency(
            &id,
            &message_id,
            &chaski_log::IdempotencyRecord {
                partition,
                sequence: receipt.first_sequence,
                timestamp_ns: receipt.timestamp_ns,
                payload_sha256,
            },
        )?;

        self.notify_stream(&id).await;

        Ok(PublishOutcome {
            message_id,
            partition,
            sequence: receipt.first_sequence,
            timestamp_ns: receipt.timestamp_ns,
            deduplicated: false,
        })
    }

    async fn promote_due_delayed(&self) -> BrokerResult<()> {
        let due = self.meta.pop_due_delayed(now_ns(), 128)?;
        for item in due {
            let id = StreamId::new(&item.namespace, &item.stream);
            let Some(meta) = self.meta.get_stream(&id)? else {
                continue;
            };
            let key_str = String::from_utf8_lossy(&item.key);
            let partition = self.select_partition(&key_str, meta.config.partitions);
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
                .append(&id, partition, meta.config.fsync_policy, vec![rec])
                .await?;
            self.meta.put_idempotency(
                &id,
                &item.id,
                &chaski_log::IdempotencyRecord {
                    partition,
                    sequence: receipt.first_sequence,
                    timestamp_ns: receipt.timestamp_ns,
                    payload_sha256,
                },
            )?;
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

    async fn notify_stream(&self, id: &StreamId) {
        let map = self.notifiers.read().await;
        if let Some(tx) = map.get(id) {
            let _ = tx.send(LiveEvent);
        }
    }

    /// Reads up to `limit` historical events from `(namespace, stream)` starting at `from_sequence`
    /// across all partitions, sorted by `(timestamp_ns, sequence)`.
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
                .read(&id, p, from_sequence.max(1), cap, 8 * 1024 * 1024)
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
        }

        out.sort_by_key(|d| {
            (
                d.event.as_ref().map_or(0, |e| e.time_ns),
                d.partition,
                d.sequence,
            )
        });
        if out.len() > cap {
            out.truncate(cap);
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
        if opts.max_in_flight == 0 {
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
                    .run_ephemeral_subscription(id, partitions, opts, tx, &mut live_rx)
                    .await;
            } else {
                broker
                    .run_group_subscription(id, partitions, opts, tx, &mut live_rx)
                    .await;
            }
        });

        Ok(rx)
    }

    async fn run_ephemeral_subscription(
        &self,
        id: StreamId,
        partitions: u32,
        opts: SubscriptionOptions,
        tx: mpsc::Sender<Delivery>,
        live_rx: &mut broadcast::Receiver<LiveEvent>,
    ) {
        let mut next_seq: Vec<u64> = Vec::with_capacity(partitions as usize);
        for p in 0..partitions {
            let start = match opts.start_position {
                StartPosition::Latest => self
                    .log
                    .partition_stats(&id, p)
                    .await
                    .map_or(1, |s| s.next_sequence),
                StartPosition::Sequence => opts.start_sequence.max(1),
                StartPosition::Timestamp => self
                    .log
                    .read_by_timestamp(&id, p, opts.start_timestamp_ns, 1)
                    .await
                    .ok()
                    .and_then(|v| v.first().map(|r| r.sequence))
                    .unwrap_or(1),
                StartPosition::Unspecified | StartPosition::Earliest => 1,
            };
            next_seq.push(start);
        }

        loop {
            let mut delivered_any = false;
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

            if !delivered_any {
                tokio::select! {
                    () = tx.closed() => return,
                    _ = live_rx.recv() => {}
                    () = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn run_group_subscription(
        &self,
        id: StreamId,
        partitions: u32,
        opts: SubscriptionOptions,
        tx: mpsc::Sender<Delivery>,
        live_rx: &mut broadcast::Receiver<LiveEvent>,
    ) {
        let group = opts.consumer_group.clone();
        let vis_ns =
            i64::try_from(opts.visibility_timeout_ms.saturating_mul(1_000_000)).unwrap_or(i64::MAX);

        loop {
            let mut delivered_any = false;
            let current_ns = now_ns();

            // 1. Check expired in-flight deliveries for redelivery or DLQ.
            if let Ok(in_flight) = self.meta.list_in_flight(&id, &group) {
                for mut item in in_flight {
                    if item.visible_at_ns > current_ns {
                        continue;
                    }

                    if item.attempt >= opts.max_deliveries {
                        // Route to DLQ and remove from in-flight.
                        if let Ok(recs) = self
                            .log
                            .read(&id, item.partition, item.sequence, 1, usize::MAX)
                            .await
                            && let Some(rec) = recs.first()
                        {
                            let _ = self
                                .send_to_dlq(&id, &group, rec, "max_deliveries exceeded")
                                .await;
                        }
                        let _ = self.meta.remove_in_flight(&id, &group, &item.delivery_id);
                        continue;
                    }

                    // Redeliver with incremented attempt and refreshed visibility timeout.
                    if let Ok(recs) = self
                        .log
                        .read(&id, item.partition, item.sequence, 1, usize::MAX)
                        .await
                        && let Some(rec) = recs.first()
                        && let Ok(env) = stored_record_to_envelope(rec)
                    {
                        item.attempt = item.attempt.saturating_add(1);
                        item.consumer_id.clone_from(&opts.consumer_id);
                        item.visible_at_ns = current_ns.saturating_add(vis_ns);
                        let _ = self.meta.put_in_flight(&id, &group, &item);

                        let delivery = Delivery {
                            delivery_id: item.delivery_id,
                            namespace: id.namespace.clone(),
                            stream: id.name.clone(),
                            partition: item.partition,
                            sequence: item.sequence,
                            delivery_attempt: item.attempt,
                            event: Some(env),
                        };
                        if tx.send(delivery).await.is_err() {
                            return;
                        }
                        delivered_any = true;
                    }
                }
            }

            // 2. Dispatch new records if below max_in_flight.
            let current_in_flight = self.meta.list_in_flight(&id, &group).map_or(0, |v| v.len());
            if current_in_flight < opts.max_in_flight as usize {
                let budget = (opts.max_in_flight as usize).saturating_sub(current_in_flight);
                let mut dispatched = 0usize;

                for p in 0..partitions {
                    if dispatched >= budget {
                        break;
                    }
                    let cursor = match self.meta.get_cursor(&id, &group, p) {
                        Ok(Some(c)) => c,
                        Ok(None) => {
                            let initial = match opts.start_position {
                                StartPosition::Latest => self
                                    .log
                                    .partition_stats(&id, p)
                                    .await
                                    .map_or(0, |s| s.next_sequence.saturating_sub(1)),
                                StartPosition::Sequence => opts.start_sequence.saturating_sub(1),
                                _ => 0,
                            };
                            let _ = self.meta.set_cursor(&id, &group, p, initial);
                            initial
                        }
                        Err(_) => return,
                    };

                    let from_seq = cursor.saturating_add(1);
                    let remaining = budget.saturating_sub(dispatched);
                    let Ok(records) = self
                        .log
                        .read(&id, p, from_seq, remaining, 4 * 1024 * 1024)
                        .await
                    else {
                        return;
                    };

                    for rec in records {
                        let _ = self.meta.set_cursor(&id, &group, p, rec.sequence);
                        if rec.is_expired(current_ns) {
                            continue;
                        }
                        let Ok(env) = stored_record_to_envelope(&rec) else {
                            continue;
                        };
                        let delivery_id = Uuid::now_v7().to_string();
                        let lease = InFlightRecord {
                            delivery_id: delivery_id.clone(),
                            partition: p,
                            sequence: rec.sequence,
                            consumer_id: opts.consumer_id.clone(),
                            attempt: 1,
                            visible_at_ns: current_ns.saturating_add(vis_ns),
                        };
                        let _ = self.meta.put_in_flight(&id, &group, &lease);

                        let delivery = Delivery {
                            delivery_id,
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
                        dispatched += 1;
                        delivered_any = true;
                    }
                }
            }

            if !delivered_any {
                tokio::select! {
                    () = tx.closed() => return,
                    _ = live_rx.recv() => {}
                    () = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
        }
    }

    // --- Ack / Nack / Consumer Groups ---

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
        let id = StreamId::new(normalize_namespace(namespace), stream);
        let removed = self.meta.remove_in_flight(&id, group, delivery_id)?;
        Ok(removed.is_some())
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
        let meta = self
            .meta
            .get_stream(&id)?
            .ok_or_else(|| BrokerError::StreamNotFound {
                namespace: id.namespace.clone(),
                name: id.name.clone(),
            })?;

        let Some(mut item) = self.meta.remove_in_flight(&id, group, delivery_id)? else {
            return Err(BrokerError::DeliveryNotFound(delivery_id.to_owned()));
        };

        if item.attempt >= meta.config.max_deliveries {
            if let Ok(recs) = self
                .log
                .read(&id, item.partition, item.sequence, 1, usize::MAX)
                .await
                && let Some(rec) = recs.first()
            {
                self.send_to_dlq(&id, group, rec, reason).await?;
            }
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
        item.visible_at_ns = now_ns().saturating_add(backoff_ns);
        self.meta.put_in_flight(&id, group, &item)?;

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
            let _ = self.create_stream(cfg);
        }

        let mut env = stored_record_to_envelope(rec)?;
        // Generate a fresh message ID for the DLQ entry to avoid idempotency collision.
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
        env.id = Uuid::now_v7().to_string();
        env.deliver_at_ns = 0;

        let _ = self
            .publish(&source_stream.namespace, &dlq_name, env)
            .await?;
        Ok(())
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
        let committed_offsets = all.get(group).cloned().unwrap_or_default();
        let in_flight_count = self.meta.list_in_flight(&id, group)?.len() as u64;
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
        for (group, committed_offsets) in all {
            let in_flight_count = self.meta.list_in_flight(&id, &group)?.len() as u64;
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
    pub fn reset_cursor(
        &self,
        namespace: &str,
        stream: &str,
        group: &str,
        partition: u32,
        sequence: u64,
    ) -> BrokerResult<()> {
        let id = StreamId::new(normalize_namespace(namespace), stream);
        self.meta.set_cursor(&id, group, partition, sequence)?;
        Ok(())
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

fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}
