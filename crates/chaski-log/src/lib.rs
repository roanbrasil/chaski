//! Durable append-only event log, storage traits, and crash recovery for Chaski.

mod capacity;
pub mod embedded;
pub mod error;
pub mod meta;
pub mod raft;
pub mod segment;
pub mod snapshot;
pub mod store;
pub mod timing;
pub mod types;

pub use embedded::EmbeddedLogStore;
pub use error::{LogError, LogResult};
pub use meta::MetaStore;
pub use raft::{
    Append, AppendEntriesRequest, AppendEntriesResponse, ApplyHook, ClusterStatus, DedupKey,
    InMemoryNodeTransport, InMemoryRaftNetwork, MAX_ENTRY_BYTES, NodeId, RaftCommand, RaftEntry,
    RaftLogStore, RaftNode, RaftRole, RaftSequencer, RaftTiming, RaftTransport, ReplicatedRecord,
    RequestVoteRequest, RequestVoteResponse, SingleNodeTransport, SnapshotReport,
};
pub use segment::{PartitionLog, SegmentOptions};
pub use store::{LocalSequencer, LogStore, Sequencer};
pub use types::{
    AppendReceipt, CompactionStats, DelayedRecord, ForkOrigin, FsyncPolicy, IdempotencyRecord,
    InFlightRecord, LogRecord, PartitionStats, StoredRecord, StreamConfig, StreamId,
    StreamMetadata,
};
