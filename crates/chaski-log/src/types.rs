//! Core storage types shared across `chaski-log` and upper layers.

use std::fmt;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// Unique identifier for a stream within a namespace.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct StreamId {
    /// Tenant namespace (default: `"default"`).
    pub namespace: String,
    /// Stream name within the namespace.
    pub name: String,
}

impl StreamId {
    /// Creates a new [`StreamId`].
    #[must_use]
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
        }
    }

    /// Returns a canonical `"namespace/name"` key.
    #[must_use]
    pub fn key(&self) -> String {
        format!("{}/{}", self.namespace, self.name)
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.namespace, self.name)
    }
}

/// Durability policy controlling when segment writes are flushed via `fsync`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum FsyncPolicy {
    /// Call `sync_data()` on every append batch (zero acknowledged data loss).
    Always,
    /// Group-commit `sync_data()` at a fixed interval in milliseconds.
    Interval {
        /// Flush interval in milliseconds.
        interval_ms: u64,
    },
    /// Rely on the OS page cache (fastest, suitable for dev/ephemeral streams).
    Os,
}

impl Default for FsyncPolicy {
    fn default() -> Self {
        Self::Interval { interval_ms: 10 }
    }
}

/// Configuration for a named Chaski stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamConfig {
    /// Namespace owning this stream.
    pub namespace: String,
    /// Stream name.
    pub name: String,
    /// Number of partitions (minimum 1).
    pub partitions: u32,
    /// Durability `fsync` policy.
    pub fsync_policy: FsyncPolicy,
    /// Maximum retention age in milliseconds (`0` = unlimited).
    pub retention_max_age_ms: u64,
    /// Maximum retention size in bytes per partition (`0` = unlimited).
    pub retention_max_bytes: u64,
    /// Whether this stream skips schema validation.
    pub schemaless: bool,
    /// Require client-encrypted agent envelopes.
    #[serde(default)]
    pub encrypted: bool,
    /// Whether key-based log compaction is enabled.
    pub compaction_enabled: bool,
    /// Maximum delivery attempts before routing to `<stream>.dlq`.
    pub max_deliveries: u32,
    /// Default consumer visibility timeout in milliseconds.
    pub visibility_timeout_ms: u64,
}

impl StreamConfig {
    /// Creates a [`StreamConfig`] with sensible defaults.
    #[must_use]
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
            partitions: 1,
            fsync_policy: FsyncPolicy::default(),
            retention_max_age_ms: 0,
            retention_max_bytes: 0,
            schemaless: true,
            encrypted: false,
            compaction_enabled: false,
            max_deliveries: 5,
            visibility_timeout_ms: 30_000,
        }
    }

    /// Returns the [`StreamId`] for this configuration.
    #[must_use]
    pub fn id(&self) -> StreamId {
        StreamId::new(self.namespace.clone(), self.name.clone())
    }
}

/// Persisted stream metadata record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamMetadata {
    /// Immutable identity of this incarnation of a stream.
    #[serde(default)]
    pub stream_id: String,
    /// Stream configuration.
    pub config: StreamConfig,
    /// Creation timestamp in nanoseconds since Unix epoch.
    pub created_at_ns: i64,
    /// Where the stream was forked from, if it is a fork.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork: Option<ForkOrigin>,
}

/// The point at which a fork left its source stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkOrigin {
    /// Source stream.
    pub source: StreamId,
    /// Identity of the source stream, which its name alone does not prove.
    pub source_stream_id: String,
    /// The stream that was not a fork itself. Its schemas apply to the fork.
    pub root: StreamId,
    /// Last inherited sequence of each partition.
    pub ends: std::collections::BTreeMap<u32, u64>,
    /// When the fork is deleted, in nanoseconds since the Unix epoch. `0` keeps it.
    #[serde(default)]
    pub expires_at_ns: i64,
}

impl StreamMetadata {
    /// The stream whose schemas apply to this one.
    #[must_use]
    pub fn schema_stream(&self) -> StreamId {
        self.fork
            .as_ref()
            .map_or_else(|| self.config.id(), |fork| fork.root.clone())
    }
}

/// Input record submitted to [`crate::LogStore::append`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRecord {
    /// Partitioning / compaction key (may be empty).
    pub key: Bytes,
    /// Encoded envelope headers (Protobuf bytes).
    pub headers: Bytes,
    /// Opaque message payload.
    pub payload: Bytes,
    /// Event timestamp in nanoseconds since Unix epoch.
    pub timestamp_ns: i64,
    /// Time-to-live in milliseconds (`0` = inherit stream retention).
    pub ttl_ms: u64,
    /// Earliest delivery timestamp in nanoseconds (`0` = immediate).
    pub deliver_at_ns: i64,
}

/// Committed record read back from [`crate::LogStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredRecord {
    /// Raft term (`0` in single-node mode).
    pub raft_term: u64,
    /// Monotonic sequence number within the partition (1-based).
    pub sequence: u64,
    /// Record timestamp in nanoseconds since Unix epoch.
    pub timestamp_ns: i64,
    /// Time-to-live in milliseconds (`0` = none).
    pub ttl_ms: u64,
    /// Earliest delivery timestamp in nanoseconds (`0` = immediate).
    pub deliver_at_ns: i64,
    /// Partitioning / compaction key.
    pub key: Bytes,
    /// Encoded envelope headers.
    pub headers: Bytes,
    /// Opaque message payload.
    pub payload: Bytes,
}

impl StoredRecord {
    /// Returns `true` if this record has expired relative to `now_ns`.
    #[must_use]
    pub fn is_expired(&self, now_ns: i64) -> bool {
        if self.ttl_ms == 0 {
            return false;
        }
        let ttl_ns = i64::try_from(self.ttl_ms.saturating_mul(1_000_000)).unwrap_or(i64::MAX);
        self.timestamp_ns.saturating_add(ttl_ns) < now_ns
    }
}

/// Receipt returned after appending a batch of records to a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendReceipt {
    /// Partition index written to.
    pub partition: u32,
    /// Raft term assigned to the batch.
    pub raft_term: u64,
    /// First sequence number assigned in the batch.
    pub first_sequence: u64,
    /// Last sequence number assigned in the batch.
    pub last_sequence: u64,
    /// Timestamp of the last record in the batch.
    pub timestamp_ns: i64,
}

/// Statistics returned after running key compaction.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionStats {
    /// Number of superseded/tombstone records removed.
    pub records_removed: u64,
    /// Approximate bytes reclaimed on disk.
    pub bytes_reclaimed: u64,
}

/// Summary statistics for a single partition.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionStats {
    /// Total records currently stored in this partition.
    pub message_count: u64,
    /// Total bytes on disk across active and closed segments.
    pub byte_size: u64,
    /// Next sequence number to be assigned (`1` when empty).
    pub next_sequence: u64,
}

/// Persisted idempotency entry mapping `(stream, message_id)` to its original receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdempotencyRecord {
    /// Partition where the original message was stored.
    pub partition: u32,
    /// Sequence number assigned to the original message.
    pub sequence: u64,
    /// Original commit timestamp in nanoseconds.
    pub timestamp_ns: i64,
    /// SHA-256 hex digest of the original payload bytes (prevents mismatched argument reuse).
    #[serde(default)]
    pub payload_sha256: String,
}

/// In-flight delivery tracked for a durable consumer group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InFlightRecord {
    /// Unique delivery identifier.
    pub delivery_id: String,
    /// Partition index of the delivered record.
    pub partition: u32,
    /// Sequence number of the delivered record.
    pub sequence: u64,
    /// Consumer instance ID holding the lease.
    pub consumer_id: String,
    /// 1-based delivery attempt counter.
    pub attempt: u32,
    /// Lease expiration timestamp in nanoseconds since Unix epoch.
    pub visible_at_ns: i64,
}

/// Delayed message waiting for promotion into its target stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DelayedRecord {
    /// Unique identifier for this delayed entry.
    pub id: String,
    /// Target stream namespace.
    pub namespace: String,
    /// Target stream name.
    pub stream: String,
    /// Target delivery timestamp in nanoseconds since Unix epoch.
    pub deliver_at_ns: i64,
    /// Partition key.
    pub key: Vec<u8>,
    /// Encoded envelope headers.
    pub headers: Vec<u8>,
    /// Opaque payload.
    pub payload: Vec<u8>,
    /// Original event timestamp in nanoseconds.
    pub timestamp_ns: i64,
    /// TTL in milliseconds.
    pub ttl_ms: u64,
}
