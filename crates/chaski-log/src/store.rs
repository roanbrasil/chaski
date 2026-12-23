//! Pluggable storage and sequencer traits designed for additive Raft clustering.

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;

use crate::error::LogResult;
use crate::types::{
    AppendReceipt, CompactionStats, FsyncPolicy, LogRecord, PartitionStats, StoredRecord, StreamId,
};

/// Assigns monotonic `(raft_term, sequence)` tuples for a `(StreamId, partition)`.
///
/// In single-node mode (Phases 1–9), [`LocalSequencer`] assigns `(term = 0, seq)`.
/// In Phase 10, a Raft-backed implementation proposes batches through `openraft`
/// and returns `(raft_term, raft_index)`.
pub trait Sequencer: Send + Sync {
    /// Reserves `count` contiguous sequence numbers for `(stream, partition)`.
    ///
    /// Returns `(raft_term, first_sequence)`.
    fn reserve(&self, stream: &StreamId, partition: u32, count: u64) -> (u64, u64);

    /// Return an unused reservation when the partition lock still serializes writers.
    /// Distributed sequencers retain their own ordering rules.
    fn cancel(&self, _stream: &StreamId, _partition: u32, _first: u64, _count: u64) {}

    /// Initializes the next sequence for `(stream, partition)` during crash recovery.
    fn seed(&self, stream: &StreamId, partition: u32, next_sequence: u64);
}

/// Single-node in-memory monotonic sequencer (`raft_term = 0`).
#[derive(Debug, Default)]
pub struct LocalSequencer {
    counters: Mutex<HashMap<(StreamId, u32), u64>>,
}

impl LocalSequencer {
    /// Creates an empty [`LocalSequencer`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl Sequencer for LocalSequencer {
    fn reserve(&self, stream: &StreamId, partition: u32, count: u64) -> (u64, u64) {
        let mut guard = self
            .counters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.entry((stream.clone(), partition)).or_insert(1);
        let first = *entry;
        *entry = first.saturating_add(count);
        (0, first)
    }

    fn cancel(&self, stream: &StreamId, partition: u32, first: u64, count: u64) {
        let mut counters = self
            .counters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(next) = counters.get_mut(&(stream.clone(), partition))
            && first.checked_add(count) == Some(*next)
        {
            *next = first;
        }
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

/// Pluggable durable event log abstraction.
#[async_trait]
pub trait LogStore: Send + Sync {
    /// Appends a non-empty batch of records to `(stream, partition)`.
    async fn append(
        &self,
        stream: &StreamId,
        partition: u32,
        fsync: FsyncPolicy,
        batch: Vec<LogRecord>,
    ) -> LogResult<AppendReceipt>;

    /// Reads records starting at `from_sequence` (inclusive) up to `max_records` and `max_bytes`.
    async fn read(
        &self,
        stream: &StreamId,
        partition: u32,
        from_sequence: u64,
        max_records: usize,
        max_bytes: usize,
    ) -> LogResult<Vec<StoredRecord>>;

    /// Reads records with `timestamp_ns >= from_timestamp_ns` up to `max_records`.
    async fn read_by_timestamp(
        &self,
        stream: &StreamId,
        partition: u32,
        from_timestamp_ns: i64,
        max_records: usize,
    ) -> LogResult<Vec<StoredRecord>>;

    /// Enforces age- and size-based retention on `(stream, partition)`.
    async fn enforce_retention(
        &self,
        stream: &StreamId,
        partition: u32,
        now_ns: i64,
        max_age_ms: u64,
        max_bytes: u64,
    ) -> LogResult<CompactionStats>;

    /// Compacts `(stream, partition)` by retaining only the latest record per non-empty key.
    async fn compact_by_key(&self, stream: &StreamId, partition: u32)
    -> LogResult<CompactionStats>;

    /// Returns message count, byte size, and next sequence for `(stream, partition)`.
    async fn partition_stats(&self, stream: &StreamId, partition: u32)
    -> LogResult<PartitionStats>;

    /// Permanently removes all on-disk segment files for `stream`.
    async fn delete_stream_data(&self, stream: &StreamId) -> LogResult<()>;
}
