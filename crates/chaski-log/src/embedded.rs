//! Embedded filesystem-backed [`LogStore`] implementation.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::{Mutex, RwLock};

use crate::error::LogResult;
use crate::segment::{PartitionLog, SegmentOptions};
use crate::store::{LocalSequencer, LogStore, Sequencer};
use crate::types::{
    AppendReceipt, CompactionStats, FsyncPolicy, LogRecord, PartitionStats, StoredRecord, StreamId,
};

type PartitionKey = (StreamId, u32);

/// Embedded Rust [`LogStore`] storing append-only segments under `<data_dir>/streams/`.
pub struct EmbeddedLogStore {
    root_dir: PathBuf,
    sync_pass: Arc<Mutex<()>>,
    capacity: crate::capacity::Capacity,
    options: SegmentOptions,
    sequencer: Arc<dyn Sequencer>,
    partitions: RwLock<HashMap<PartitionKey, Arc<Mutex<PartitionLog>>>>,
}

impl std::fmt::Debug for EmbeddedLogStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmbeddedLogStore")
            .field("root_dir", &self.root_dir)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl EmbeddedLogStore {
    /// Opens an [`EmbeddedLogStore`] rooted at `data_dir` with default [`SegmentOptions`]
    /// and a [`LocalSequencer`].
    ///
    /// # Errors
    /// Returns [`crate::LogError::Io`] if the streams directory cannot be created.
    pub fn open(data_dir: impl AsRef<Path>) -> LogResult<Self> {
        Self::open_with_options(
            data_dir,
            SegmentOptions {
                drop_damaged_records: std::env::var("CHASKI_DROP_DAMAGED_RECORDS")
                    .is_ok_and(|v| v == "true" || v == "1"),
                ..SegmentOptions::default()
            },
            Arc::new(LocalSequencer::new()),
        )
    }

    /// Opens an [`EmbeddedLogStore`] with custom [`SegmentOptions`] and [`Sequencer`].
    ///
    /// # Errors
    /// Returns [`crate::LogError::Io`] if the streams directory cannot be created.
    pub fn open_with_options(
        data_dir: impl AsRef<Path>,
        options: SegmentOptions,
        sequencer: Arc<dyn Sequencer>,
    ) -> LogResult<Self> {
        let root_dir = data_dir.as_ref().join("streams");
        std::fs::create_dir_all(&root_dir)?;
        Ok(Self {
            root_dir,
            sync_pass: Arc::default(),
            capacity: crate::capacity::Capacity::load()?,
            options,
            sequencer,
            partitions: RwLock::new(HashMap::new()),
        })
    }

    /// Flushes all open dirty partition segments to disk (used by interval fsync task
    /// and graceful shutdown).
    ///
    /// # Errors
    /// Returns the first [`crate::LogError::Io`] after trying every partition, so one failing
    /// partition does not leave the others unsynced.
    pub async fn sync_all_dirty(&self) -> LogResult<()> {
        // One consumer of each writeback error cursor. Once begun, finish even
        // when a caller drops its flush future during the blocking I/O.
        let pass = self.sync_pass.clone().lock_owned().await;
        let handles: Vec<Arc<Mutex<PartitionLog>>> = {
            let map = self.partitions.read().await;
            map.values().cloned().collect()
        };
        tokio::spawn(async move {
            let _pass = pass;
            let mut result = Ok(());
            for handle in handles {
                let synced = Self::sync_partition(&handle).await;
                if result.is_ok() {
                    result = synced;
                }
            }
            result
        })
        .await
        .map_err(std::io::Error::other)?
    }

    /// Syncs without holding the partition, so publishing does not wait for the disk.
    async fn sync_partition(handle: &Mutex<PartitionLog>) -> LogResult<()> {
        let Some(sync) = handle.lock().await.begin_sync()? else {
            return Ok(());
        };
        let (sync, outcome) = tokio::task::spawn_blocking(move || {
            let outcome = sync.run();
            (sync, outcome)
        })
        .await
        .map_err(std::io::Error::other)?;
        handle.lock().await.finish_sync(&sync, outcome)
    }

    async fn get_or_open_partition(
        &self,
        stream: &StreamId,
        partition: u32,
    ) -> LogResult<Arc<Mutex<PartitionLog>>> {
        let key = (stream.clone(), partition);
        {
            let map = self.partitions.read().await;
            if let Some(handle) = map.get(&key) {
                return Ok(Arc::clone(handle));
            }
        }

        let mut map = self.partitions.write().await;
        if let Some(handle) = map.get(&key) {
            return Ok(Arc::clone(handle));
        }

        let dir = self.partition_dir(stream, partition);
        let log = PartitionLog::open(dir, self.options)?;
        self.sequencer.seed(stream, partition, log.next_sequence());

        let handle = Arc::new(Mutex::new(log));
        map.insert(key, Arc::clone(&handle));
        Ok(handle)
    }

    fn stream_dir(&self, stream: &StreamId) -> PathBuf {
        self.root_dir.join(&stream.namespace).join(&stream.name)
    }

    fn partition_dir(&self, stream: &StreamId, partition: u32) -> PathBuf {
        self.stream_dir(stream).join(format!("p{partition:04}"))
    }
}

#[async_trait]
impl LogStore for EmbeddedLogStore {
    async fn append(
        &self,
        stream: &StreamId,
        partition: u32,
        fsync: FsyncPolicy,
        batch: Vec<LogRecord>,
    ) -> LogResult<AppendReceipt> {
        let handle = self.get_or_open_partition(stream, partition).await?;
        let mut log = handle.lock().await;

        let _ticket = self.capacity.admit(&self.root_dir, stream, &batch)?;
        let fsync = if self.capacity.force_sync() {
            FsyncPolicy::Always
        } else {
            fsync
        };
        let count = batch.len() as u64;
        let (raft_term, first_sequence) = self.sequencer.reserve(stream, partition, count);
        let last_ts = batch.last().map_or(0, |r| r.timestamp_ns);
        let last_sequence = log
            .append_batch(raft_term, first_sequence, fsync, &batch)
            .inspect_err(|err| {
                if !matches!(err, crate::LogError::Fenced) {
                    self.sequencer
                        .cancel(stream, partition, first_sequence, count);
                }
            })?;

        Ok(AppendReceipt {
            partition,
            raft_term,
            first_sequence,
            last_sequence,
            timestamp_ns: last_ts,
        })
    }

    async fn read(
        &self,
        stream: &StreamId,
        partition: u32,
        from_sequence: u64,
        max_records: usize,
        max_bytes: usize,
    ) -> LogResult<Vec<StoredRecord>> {
        let handle = self.get_or_open_partition(stream, partition).await?;
        let log = handle.lock().await;
        log.read(from_sequence, max_records, max_bytes)
    }

    async fn read_by_timestamp(
        &self,
        stream: &StreamId,
        partition: u32,
        from_timestamp_ns: i64,
        max_records: usize,
    ) -> LogResult<Vec<StoredRecord>> {
        let handle = self.get_or_open_partition(stream, partition).await?;
        let log = handle.lock().await;
        log.read_by_timestamp(from_timestamp_ns, max_records)
    }

    async fn enforce_retention(
        &self,
        stream: &StreamId,
        partition: u32,
        now_ns: i64,
        max_age_ms: u64,
        max_bytes: u64,
    ) -> LogResult<CompactionStats> {
        let handle = self.get_or_open_partition(stream, partition).await?;
        let mut log = handle.lock().await;
        log.enforce_retention(now_ns, max_age_ms, max_bytes)
    }

    async fn compact_by_key(
        &self,
        stream: &StreamId,
        partition: u32,
    ) -> LogResult<CompactionStats> {
        let handle = self.get_or_open_partition(stream, partition).await?;
        let mut log = handle.lock().await;
        log.compact_by_key()
    }

    async fn partition_stats(
        &self,
        stream: &StreamId,
        partition: u32,
    ) -> LogResult<PartitionStats> {
        let handle = self.get_or_open_partition(stream, partition).await?;
        let log = handle.lock().await;
        Ok(log.stats())
    }

    async fn delete_stream_data(&self, stream: &StreamId) -> LogResult<()> {
        {
            let mut map = self.partitions.write().await;
            map.retain(|(s, _), _| s != stream);
        }
        let dir = self.stream_dir(stream);
        if dir.exists() {
            std::fs::remove_dir_all(dir)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelled_flush_finishes_before_the_next_sync_pass() -> LogResult<()> {
        let dir = tempfile::tempdir()?;
        let store = Arc::new(EmbeddedLogStore::open(dir.path())?);
        let stream = StreamId::new("default", "orders");
        let record = LogRecord {
            key: bytes::Bytes::new(),
            headers: bytes::Bytes::new(),
            payload: bytes::Bytes::from_static(b"order"),
            timestamp_ns: 1,
            ttl_ms: 0,
            deliver_at_ns: 0,
        };
        store
            .append(&stream, 0, FsyncPolicy::Os, vec![record])
            .await?;
        let handle = store.get_or_open_partition(&stream, 0).await?;
        let guard = handle.lock().await;
        let flushing = Arc::clone(&store);
        let task = tokio::spawn(async move { flushing.sync_all_dirty().await });
        // The current-thread executor polls the caller through its first
        // suspension. The worker cannot finish until we release the partition.
        while store.sync_pass.try_lock().is_ok() {
            tokio::task::yield_now().await;
        }
        task.abort();
        assert!(task.await.is_err());
        assert!(store.sync_pass.try_lock().is_err());
        drop(guard);
        let pass = store.sync_pass.lock().await;
        assert!(handle.lock().await.begin_sync()?.is_none());
        drop(pass);
        store.sync_all_dirty().await
    }
}
