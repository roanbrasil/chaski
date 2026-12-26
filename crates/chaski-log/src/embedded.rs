//! Embedded filesystem-backed [`LogStore`] implementation.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::{Mutex, RwLock};

use crate::error::LogResult;
use crate::segment::fork::ForkCopy;
use crate::segment::{PartitionLog, SegmentOptions};
use crate::store::{LocalSequencer, LogStore, Sequencer};
use crate::types::{
    AppendReceipt, CompactionStats, FsyncPolicy, LogRecord, PartitionStats, StoredRecord, StreamId,
};

type PartitionKey = (StreamId, u32);

/// Embedded Rust [`LogStore`] storing append-only segments under `<data_dir>/streams/`.
pub struct EmbeddedLogStore {
    root_dir: PathBuf,
    /// Forks being copied, outside the namespaces.
    pending_forks: PathBuf,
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
        let capacity = crate::capacity::Capacity::load()?;
        let mut options = options;
        if capacity.has_quotas() {
            // Quotas count file sizes.
            options.reserve_bytes = 0;
        }
        Ok(Self {
            root_dir,
            pending_forks: data_dir.as_ref().join("pending-forks"),
            capacity,
            sync_pass: Arc::default(),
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

    /// Starts a copy of every partition below `dir`, up to its last event. Closed segments are
    /// shared on disk; the open one is copied when the returned copies finish. Returns the next
    /// sequence of each partition as well.
    ///
    /// Nothing may be appended meanwhile, or the copies belong to different moments.
    pub(crate) async fn begin_copy(
        &self,
        dir: &Path,
    ) -> LogResult<(HashMap<PartitionKey, u64>, Vec<ForkCopy>)> {
        let mut ends = HashMap::new();
        let mut copies = Vec::new();
        for (stream, partition) in self.partitions_on_disk()? {
            let handle = self.get_or_open_partition(&stream, partition).await?;
            let to = dir
                .join(&stream.namespace)
                .join(&stream.name)
                .join(format!("p{partition:04}"));
            let log = handle.lock().await;
            let copy = log.begin_fork(&to, None)?;
            // A copy starts after its last event. Without the newest events, removed by retention,
            // it would give their sequences out again.
            if copy.end() + 1 != log.next_sequence() {
                return Err(crate::LogError::Corruption(format!(
                    "partition {partition} of '{}' no longer holds its last event",
                    stream.key()
                )));
            }
            ends.insert((stream, partition), log.next_sequence());
            copies.push(copy);
        }
        Ok((ends, copies))
    }

    fn partitions_on_disk(&self) -> LogResult<Vec<PartitionKey>> {
        fn dirs(path: &Path) -> LogResult<Vec<String>> {
            let mut names = Vec::new();
            for entry in std::fs::read_dir(path)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    let name = entry.file_name().into_string().map_err(|name| {
                        crate::LogError::Corruption(format!(
                            "directory {} is not UTF-8",
                            name.display()
                        ))
                    })?;
                    names.push(name);
                }
            }
            Ok(names)
        }
        let mut found = Vec::new();
        for namespace in dirs(&self.root_dir)? {
            for name in dirs(&self.root_dir.join(&namespace))? {
                for partition in dirs(&self.root_dir.join(&namespace).join(&name))? {
                    if let Some(number) = partition.strip_prefix('p').and_then(|p| p.parse().ok()) {
                        found.push((StreamId::new(&namespace, &name), number));
                    }
                }
            }
        }
        Ok(found)
    }

    /// Copies `source` for a fork with identity `token`, up to `at` or in full. The copy is not a
    /// stream before [`Self::install_fork`]. Returns the last sequence of each partition.
    ///
    /// # Errors
    /// Returns storage or capacity errors. Nothing is left behind then.
    pub async fn prepare_fork(
        &self,
        source: &StreamId,
        target: &StreamId,
        partitions: u32,
        at: Option<u64>,
        token: &str,
    ) -> LogResult<BTreeMap<u32, u64>> {
        let stage = self.pending_forks.join(token);
        let copied = async {
            let _ticket = self.capacity.admit(&self.root_dir, target, &[])?;
            let mut ends = BTreeMap::new();
            for partition in 0..partitions {
                let handle = self.get_or_open_partition(source, partition).await?;
                let dir = stage.join(format!("p{partition:04}"));
                let copy = handle.lock().await.begin_fork(&dir, at)?;
                let end = tokio::task::spawn_blocking(move || copy.finish())
                    .await
                    .map_err(std::io::Error::other)??;
                ends.insert(partition, end);
            }
            #[cfg(unix)]
            std::fs::File::open(&stage)?.sync_all()?;
            Ok(ends)
        }
        .await;
        if copied.is_err() {
            self.discard_fork(token);
        }
        copied
    }

    /// Turns a prepared copy into the data of `target`, together with `register`, which creates
    /// the stream. After a crash in between, [`Self::recover_forks`] completes it.
    ///
    /// # Errors
    /// Returns the error of `register` or of the filesystem.
    pub async fn install_fork<T>(
        &self,
        target: &StreamId,
        token: &str,
        register: impl FnOnce() -> LogResult<T>,
    ) -> LogResult<T> {
        // Nobody can open the partitions of the new stream before they are in place.
        let _partitions = self.partitions.write().await;
        let result = if self.stream_dir(target).exists() {
            Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists).into())
        } else {
            register()
        };
        match result {
            Ok(value) => {
                self.place_fork(target, token)?;
                Ok(value)
            }
            Err(err) => {
                self.discard_fork(token);
                Err(err)
            }
        }
    }

    fn place_fork(&self, target: &StreamId, token: &str) -> LogResult<()> {
        let dir = self.stream_dir(target);
        let parent = self.root_dir.join(&target.namespace);
        std::fs::create_dir_all(&parent)?;
        std::fs::rename(self.pending_forks.join(token), dir)?;
        #[cfg(unix)]
        for dir in [&parent, &self.root_dir] {
            std::fs::File::open(dir)?.sync_all()?;
        }
        Ok(())
    }

    fn discard_fork(&self, token: &str) {
        let _ = std::fs::remove_dir_all(self.pending_forks.join(token));
    }

    /// Completes forks interrupted after their stream was created, and removes the other copies.
    /// `find` returns the stream with a given identity.
    ///
    /// # Errors
    /// Returns filesystem errors.
    pub fn recover_forks(&self, find: impl Fn(&str) -> Option<StreamId>) -> LogResult<()> {
        let entries = match std::fs::read_dir(&self.pending_forks) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(err.into()),
        };
        for entry in entries {
            let token = entry?.file_name().to_string_lossy().into_owned();
            match find(&token) {
                Some(target) => self.place_fork(&target, &token)?,
                None => self.discard_fork(&token),
            }
        }
        Ok(())
    }

    /// Appends `batch` only if `next_sequence` is still the next one. Returns `None` otherwise.
    ///
    /// # Errors
    /// Returns the errors of [`LogStore::append`].
    pub async fn append_if_next(
        &self,
        stream: &StreamId,
        partition: u32,
        next_sequence: u64,
        fsync: FsyncPolicy,
        batch: &[LogRecord],
    ) -> LogResult<Option<AppendReceipt>> {
        let handle = self.get_or_open_partition(stream, partition).await?;
        let mut log = handle.lock().await;
        if log.next_sequence() != next_sequence {
            return Ok(None);
        }
        self.append_locked(&mut log, stream, partition, fsync, batch)
            .map(Some)
    }

    fn append_locked(
        &self,
        log: &mut PartitionLog,
        stream: &StreamId,
        partition: u32,
        fsync: FsyncPolicy,
        batch: &[LogRecord],
    ) -> LogResult<AppendReceipt> {
        let _ticket = self.capacity.admit(&self.root_dir, stream, batch)?;
        let fsync = if self.capacity.force_sync() {
            FsyncPolicy::Always
        } else {
            fsync
        };
        let count = batch.len() as u64;
        let (raft_term, first_sequence) = self.sequencer.reserve(stream, partition, count);
        let last_ts = batch.last().map_or(0, |r| r.timestamp_ns);
        let last_sequence = log
            .append_batch(raft_term, first_sequence, fsync, batch)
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
        let bytes: usize = batch
            .iter()
            .map(|r| r.payload.len() + r.headers.len())
            .sum();
        // Before the append: a caller that gives up while it waits must leave nothing behind.
        if !matches!(fsync, FsyncPolicy::Always)
            && let Some(wait) = log.pace(u64::try_from(bytes).unwrap_or(u64::MAX))
        {
            tokio::time::sleep(wait).await;
        }
        self.append_locked(&mut log, stream, partition, fsync, &batch)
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
        let mut results = Vec::new();
        let (mut bytes, mut next, mut end) = (0, from_sequence, None);
        // The partition is held only to open a segment, so publishing does not wait for the read.
        while max_records > 0 && end.is_none_or(|end| next <= end) {
            let Some(part) = handle.lock().await.begin_read(next)? else {
                break;
            };
            next = part.last_sequence + 1;
            end = end.or(Some(part.end));
            if part.run(
                from_sequence,
                max_records,
                max_bytes,
                &mut results,
                &mut bytes,
            )? {
                break;
            }
        }
        Ok(results)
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
