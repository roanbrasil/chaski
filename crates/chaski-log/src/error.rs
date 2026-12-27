//! Error types for the Chaski storage engine.

use thiserror::Error;

/// Result alias for storage operations.
pub type LogResult<T> = Result<T, LogError>;

/// Errors returned by [`crate::LogStore`] and [`crate::MetaStore`].
#[derive(Debug, Error)]
pub enum LogError {
    /// Failed rollback or uncertain durability. Requires operator verification.
    #[error("partition fenced after storage error")]
    Fenced,
    /// Admission rejected due to a storage limit.
    #[error("storage unavailable: {0}")]
    Capacity(&'static str),
    /// Underlying filesystem I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Corrupt segment header or record detected on disk.
    #[error("corrupt log data: {0}")]
    Corruption(String),

    /// Stream does not exist.
    #[error("stream not found: {namespace}/{name}")]
    StreamNotFound {
        /// Stream namespace.
        namespace: String,
        /// Stream name.
        name: String,
    },

    /// Stream already exists.
    #[error("stream already exists: {namespace}/{name}")]
    StreamAlreadyExists {
        /// Stream namespace.
        namespace: String,
        /// Stream name.
        name: String,
    },

    /// Requested partition is out of range for the stream.
    #[error("invalid partition {partition} (stream has {partitions} partitions)")]
    InvalidPartition {
        /// Requested partition index.
        partition: u32,
        /// Configured partition count.
        partitions: u32,
    },

    /// Record exceeds maximum allowed frame size.
    #[error("record size {size} exceeds maximum allowed {max}")]
    RecordTooLarge {
        /// Actual record size in bytes.
        size: usize,
        /// Maximum allowed size in bytes.
        max: usize,
    },

    /// Embedded metadata store (`redb`) error.
    #[error("metadata store error: {0}")]
    Meta(String),

    /// Serialization / deserialization error.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Invalid configuration or input parameter.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Node is not the current Raft leader.
    #[error("not leader (current leader: {leader_id:?})")]
    NotLeader {
        /// Known leader node ID, if any.
        leader_id: Option<u64>,
    },

    /// Cluster could not reach quorum for a write or election.
    #[error("raft quorum not reached: {acks}/{needed} acknowledgements")]
    NoQuorum {
        /// Acknowledgements received.
        acks: usize,
        /// Minimum quorum required (`> N / 2`).
        needed: usize,
    },

    /// A conditional append found the partition at another sequence and stored nothing.
    #[error("the partition continues at sequence {next}, not at {expected}")]
    SequenceMoved {
        /// Sequence that the append asked for.
        expected: u64,
        /// Sequence at which the partition continues.
        next: u64,
    },

    /// An earlier append with the same key stored different content.
    #[error("idempotency conflict: stored digest {expected}, new digest {actual}")]
    IdempotencyConflict {
        /// Digest of the stored content.
        expected: String,
        /// Digest of the rejected content.
        actual: String,
    },

    /// Raft transport or replication error.
    #[error("raft error: {0}")]
    Raft(String),
}

impl LogError {
    /// Stable capacity signal across the segment and writer boundaries.
    #[must_use]
    pub fn capacity(&self) -> Option<&'static str> {
        match self {
            Self::Capacity(reason) => Some(reason),
            Self::Io(e) if e.kind() == std::io::ErrorKind::FileTooLarge => Some("file_limit"),
            Self::Io(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
                ) =>
            {
                Some("disk_full")
            }
            _ => None,
        }
    }
}
