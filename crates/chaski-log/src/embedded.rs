//! Embedded filesystem-backed [`LogStore`] implementation with cross-stream
//! Group Commit WAL (`.group.wal`) for [`FsyncPolicy::Always`].

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};

use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot};

use crate::error::{LogError, LogResult};
use crate::segment::{PartitionLog, SegmentOptions};
use crate::store::{LocalSequencer, LogStore, Sequencer};
use crate::types::{
    AppendReceipt, CompactionStats, FsyncPolicy, LogRecord, PartitionStats, StoredRecord, StreamId,
};
use crate::wal::{GroupWal, encode_wal_entry};

type PartitionKey = (StreamId, u32);
type PartitionMap = Arc<StdRwLock<HashMap<PartitionKey, Arc<PartitionHandle>>>>;

struct PartitionHandle {
    stream: StreamId,
    partition: u32,
    log: StdMutex<PartitionLog>,
}

enum WalCommand {
    Append {
        handle: Arc<PartitionHandle>,
        batch: Vec<LogRecord>,
        reply: oneshot::Sender<LogResult<AppendReceipt>>,
    },
    Checkpoint {
        reply: oneshot::Sender<LogResult<()>>,
    },
}

/// Embedded Rust [`LogStore`] storing append-only segments under `<data_dir>/streams/`
/// with a shared Group Commit WAL (`.group.wal`) for `FsyncPolicy::Always`.
pub struct EmbeddedLogStore {
    root_dir: PathBuf,
    options: SegmentOptions,
    sequencer: Arc<dyn Sequencer>,
    partitions: PartitionMap,
    wal_tx: mpsc::Sender<WalCommand>,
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
            SegmentOptions::default(),
            Arc::new(LocalSequencer::new()),
        )
    }

    /// Opens an [`EmbeddedLogStore`] with custom [`SegmentOptions`] and [`Sequencer`],
    /// replaying any committed `.group.wal` entries that were not yet checkpointed to segments.
    ///
    /// # Errors
    /// Returns [`crate::LogError::Io`] if the streams directory or WAL cannot be initialized.
    pub fn open_with_options(
        data_dir: impl AsRef<Path>,
        options: SegmentOptions,
        sequencer: Arc<dyn Sequencer>,
    ) -> LogResult<Self> {
        let root_dir = data_dir.as_ref().join("streams");
        std::fs::create_dir_all(&root_dir)?;

        let (mut wal, replay_entries) = GroupWal::open_and_read(&root_dir)?;
        if !replay_entries.is_empty() {
            let mut replayed_logs: HashMap<PartitionKey, PartitionLog> = HashMap::new();
            for entry in replay_entries {
                let key = (entry.stream.clone(), entry.partition);
                let log = match replayed_logs.entry(key) {
                    std::collections::hash_map::Entry::Occupied(o) => o.into_mut(),
                    std::collections::hash_map::Entry::Vacant(v) => {
                        let dir = partition_dir_for(&root_dir, &entry.stream, entry.partition);
                        v.insert(PartitionLog::open(dir, options)?)
                    }
                };
                let next_seq = log.next_sequence();
                let batch_end = entry
                    .first_sequence
                    .saturating_add(entry.records.len() as u64);
                if batch_end <= next_seq {
                    continue;
                }
                let skip = usize::try_from(next_seq.saturating_sub(entry.first_sequence))
                    .unwrap_or(entry.records.len());
                if skip < entry.records.len() {
                    let start_seq = entry.first_sequence.saturating_add(skip as u64);
                    log.append_batch(
                        entry.raft_term,
                        start_seq,
                        FsyncPolicy::Os,
                        &entry.records[skip..],
                    )?;
                }
            }
            for log in replayed_logs.values_mut() {
                log.sync_if_dirty()?;
            }
            wal.reset()?;
        }

        let partitions: PartitionMap = Arc::new(StdRwLock::new(HashMap::new()));
        let (wal_tx, wal_rx) = mpsc::channel::<WalCommand>(1024);
        let thread_partitions = Arc::clone(&partitions);
        let thread_sequencer = Arc::clone(&sequencer);
        std::thread::Builder::new()
            .name("chaski-wal".into())
            .spawn(move || {
                run_wal_writer(wal, wal_rx, &thread_partitions, thread_sequencer.as_ref());
            })?;

        Ok(Self {
            root_dir,
            options,
            sequencer,
            partitions,
            wal_tx,
        })
    }

    /// Flushes all open interval-dirty partition segments to disk (called on the
    /// periodic 10ms interval fsync tick; WAL-backed `FsyncPolicy::Always` writes
    /// are already durable in `.group.wal` and are flushed on WAL checkpoint).
    ///
    /// # Errors
    /// Returns [`crate::LogError::Io`] if any partition fails to `sync_data`.
    pub async fn sync_all_dirty(&self) -> LogResult<()> {
        let partitions = Arc::clone(&self.partitions);
        tokio::task::spawn_blocking(move || {
            let handles: Vec<Arc<PartitionHandle>> = {
                let map = partitions
                    .read()
                    .map_err(|_| LogError::Corruption("partitions lock poisoned".to_owned()))?;
                map.values().cloned().collect()
            };
            for handle in handles {
                let mut log = handle
                    .log
                    .lock()
                    .map_err(|_| LogError::Corruption("partition log lock poisoned".to_owned()))?;
                log.sync_if_dirty()?;
            }
            Ok(())
        })
        .await
        .map_err(|e| LogError::Meta(format!("sync_all_dirty task failed: {e}")))?
    }

    /// Flushes all open partition segments (including WAL-backed ones) and resets `.group.wal`.
    ///
    /// # Errors
    /// Returns [`crate::LogError::Io`] if syncing or resetting the WAL fails.
    pub async fn checkpoint_wal(&self) -> LogResult<()> {
        let (tx, rx) = oneshot::channel();
        self.wal_tx
            .send(WalCommand::Checkpoint { reply: tx })
            .await
            .map_err(|_| LogError::Meta("WAL writer stopped".to_owned()))?;
        rx.await
            .map_err(|_| LogError::Meta("WAL writer dropped checkpoint reply".to_owned()))?
    }

    fn get_or_open_partition(
        &self,
        stream: &StreamId,
        partition: u32,
    ) -> LogResult<Arc<PartitionHandle>> {
        let key = (stream.clone(), partition);
        {
            let map = self
                .partitions
                .read()
                .map_err(|_| LogError::Corruption("partitions lock poisoned".to_owned()))?;
            if let Some(handle) = map.get(&key) {
                return Ok(Arc::clone(handle));
            }
        }

        let mut map = self
            .partitions
            .write()
            .map_err(|_| LogError::Corruption("partitions lock poisoned".to_owned()))?;
        if let Some(handle) = map.get(&key) {
            return Ok(Arc::clone(handle));
        }

        let dir = partition_dir_for(&self.root_dir, stream, partition);
        let log = PartitionLog::open(dir, self.options)?;
        self.sequencer.seed(stream, partition, log.next_sequence());

        let handle = Arc::new(PartitionHandle {
            stream: stream.clone(),
            partition,
            log: StdMutex::new(log),
        });
        map.insert(key, Arc::clone(&handle));
        Ok(handle)
    }

    fn stream_dir(&self, stream: &StreamId) -> PathBuf {
        self.root_dir.join(&stream.namespace).join(&stream.name)
    }
}

fn partition_dir_for(root_dir: &Path, stream: &StreamId, partition: u32) -> PathBuf {
    root_dir
        .join(&stream.namespace)
        .join(&stream.name)
        .join(format!("p{partition:04}"))
}

fn sync_all_partitions(partitions: &PartitionMap) -> LogResult<()> {
    let handles: Vec<Arc<PartitionHandle>> = {
        let map = partitions
            .read()
            .map_err(|_| LogError::Corruption("partitions lock poisoned".to_owned()))?;
        map.values().cloned().collect()
    };
    for handle in handles {
        let mut log = handle
            .log
            .lock()
            .map_err(|_| LogError::Corruption("partition log lock poisoned".to_owned()))?;
        log.sync_for_checkpoint()?;
    }
    Ok(())
}

type PendingAppend = (
    Arc<PartitionHandle>,
    Vec<LogRecord>,
    oneshot::Sender<LogResult<AppendReceipt>>,
);
type PendingReply = (
    oneshot::Sender<LogResult<AppendReceipt>>,
    LogResult<AppendReceipt>,
);

fn run_wal_writer(
    mut wal: GroupWal,
    mut rx: mpsc::Receiver<WalCommand>,
    partitions: &PartitionMap,
    sequencer: &dyn Sequencer,
) {
    let mut group_buf = Vec::with_capacity(128 * 1024);
    let mut pending_appends: Vec<PendingAppend> = Vec::with_capacity(128);
    let mut pending_checkpoints: Vec<oneshot::Sender<LogResult<()>>> = Vec::new();

    while let Some(first) = rx.blocking_recv() {
        match first {
            WalCommand::Append {
                handle,
                batch,
                reply,
            } => pending_appends.push((handle, batch, reply)),
            WalCommand::Checkpoint { reply } => pending_checkpoints.push(reply),
        }

        while pending_appends.len() < 128 {
            match rx.try_recv() {
                Ok(WalCommand::Append {
                    handle,
                    batch,
                    reply,
                }) => pending_appends.push((handle, batch, reply)),
                Ok(WalCommand::Checkpoint { reply }) => pending_checkpoints.push(reply),
                Err(_) => break,
            }
        }

        if !pending_appends.is_empty() {
            group_buf.clear();
            let mut replies: Vec<PendingReply> = Vec::with_capacity(pending_appends.len());

            for (handle, batch, reply) in pending_appends.drain(..) {
                let res = (|| -> LogResult<AppendReceipt> {
                    let mut log = handle.log.lock().map_err(|_| {
                        LogError::Corruption("partition log lock poisoned".to_owned())
                    })?;
                    let count = batch.len() as u64;
                    let (raft_term, first_sequence) =
                        sequencer.reserve(&handle.stream, handle.partition, count);
                    let last_ts = batch.last().map_or(0, |r| r.timestamp_ns);
                    let last_sequence =
                        log.append_batch_wal_backed(raft_term, first_sequence, &batch)?;
                    encode_wal_entry(
                        &handle.stream,
                        handle.partition,
                        raft_term,
                        first_sequence,
                        &batch,
                        &mut group_buf,
                    )?;
                    Ok(AppendReceipt {
                        partition: handle.partition,
                        raft_term,
                        first_sequence,
                        last_sequence,
                        timestamp_ns: last_ts,
                    })
                })();
                replies.push((reply, res));
            }

            let wal_res = wal.append_and_sync(&group_buf);
            match wal_res {
                Ok(()) => {
                    for (reply, res) in replies {
                        let _ = reply.send(res);
                    }
                }
                Err(err) => {
                    let msg = err.to_string();
                    for (reply, _) in replies {
                        let _ = reply.send(Err(LogError::Io(std::io::Error::other(msg.clone()))));
                    }
                }
            }

            if wal.needs_checkpoint() {
                let _ = sync_all_partitions(partitions).and_then(|()| wal.reset());
            }
        }

        if !pending_checkpoints.is_empty() {
            let res = sync_all_partitions(partitions).and_then(|()| wal.reset());
            match res {
                Ok(()) => {
                    for reply in pending_checkpoints.drain(..) {
                        let _ = reply.send(Ok(()));
                    }
                }
                Err(err) => {
                    let msg = err.to_string();
                    for reply in pending_checkpoints.drain(..) {
                        let _ = reply.send(Err(LogError::Io(std::io::Error::other(msg.clone()))));
                    }
                }
            }
        }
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
        let handle = self.get_or_open_partition(stream, partition)?;
        if matches!(fsync, FsyncPolicy::Always) {
            let (reply_tx, reply_rx) = oneshot::channel();
            self.wal_tx
                .send(WalCommand::Append {
                    handle,
                    batch,
                    reply: reply_tx,
                })
                .await
                .map_err(|_| LogError::Meta("WAL writer stopped".to_owned()))?;
            return reply_rx
                .await
                .map_err(|_| LogError::Meta("WAL writer dropped append reply".to_owned()))?;
        }

        let sequencer = Arc::clone(&self.sequencer);
        tokio::task::spawn_blocking(move || {
            let mut log = handle
                .log
                .lock()
                .map_err(|_| LogError::Corruption("partition log lock poisoned".to_owned()))?;
            let count = batch.len() as u64;
            let (raft_term, first_sequence) =
                sequencer.reserve(&handle.stream, handle.partition, count);
            let last_ts = batch.last().map_or(0, |r| r.timestamp_ns);
            let last_sequence = log.append_batch(raft_term, first_sequence, fsync, &batch)?;
            Ok(AppendReceipt {
                partition: handle.partition,
                raft_term,
                first_sequence,
                last_sequence,
                timestamp_ns: last_ts,
            })
        })
        .await
        .map_err(|e| LogError::Meta(format!("append task failed: {e}")))?
    }

    async fn read(
        &self,
        stream: &StreamId,
        partition: u32,
        from_sequence: u64,
        max_records: usize,
        max_bytes: usize,
    ) -> LogResult<Vec<StoredRecord>> {
        let handle = self.get_or_open_partition(stream, partition)?;
        tokio::task::spawn_blocking(move || {
            let log = handle
                .log
                .lock()
                .map_err(|_| LogError::Corruption("partition log lock poisoned".to_owned()))?;
            log.read(from_sequence, max_records, max_bytes)
        })
        .await
        .map_err(|e| LogError::Meta(format!("read task failed: {e}")))?
    }

    async fn read_by_timestamp(
        &self,
        stream: &StreamId,
        partition: u32,
        from_timestamp_ns: i64,
        max_records: usize,
    ) -> LogResult<Vec<StoredRecord>> {
        let handle = self.get_or_open_partition(stream, partition)?;
        tokio::task::spawn_blocking(move || {
            let log = handle
                .log
                .lock()
                .map_err(|_| LogError::Corruption("partition log lock poisoned".to_owned()))?;
            log.read_by_timestamp(from_timestamp_ns, max_records)
        })
        .await
        .map_err(|e| LogError::Meta(format!("read_by_timestamp task failed: {e}")))?
    }

    async fn enforce_retention(
        &self,
        stream: &StreamId,
        partition: u32,
        now_ns: i64,
        max_age_ms: u64,
        max_bytes: u64,
    ) -> LogResult<CompactionStats> {
        let handle = self.get_or_open_partition(stream, partition)?;
        tokio::task::spawn_blocking(move || {
            let mut log = handle
                .log
                .lock()
                .map_err(|_| LogError::Corruption("partition log lock poisoned".to_owned()))?;
            log.enforce_retention(now_ns, max_age_ms, max_bytes)
        })
        .await
        .map_err(|e| LogError::Meta(format!("enforce_retention task failed: {e}")))?
    }

    async fn compact_by_key(
        &self,
        stream: &StreamId,
        partition: u32,
    ) -> LogResult<CompactionStats> {
        let handle = self.get_or_open_partition(stream, partition)?;
        tokio::task::spawn_blocking(move || {
            let mut log = handle
                .log
                .lock()
                .map_err(|_| LogError::Corruption("partition log lock poisoned".to_owned()))?;
            log.compact_by_key()
        })
        .await
        .map_err(|e| LogError::Meta(format!("compact_by_key task failed: {e}")))?
    }

    async fn partition_stats(
        &self,
        stream: &StreamId,
        partition: u32,
    ) -> LogResult<PartitionStats> {
        let handle = self.get_or_open_partition(stream, partition)?;
        let log = handle
            .log
            .lock()
            .map_err(|_| LogError::Corruption("partition log lock poisoned".to_owned()))?;
        Ok(log.stats())
    }

    async fn delete_stream_data(&self, stream: &StreamId) -> LogResult<()> {
        // Checkpoint WAL first so deleted stream data can never be replayed on restart.
        self.checkpoint_wal().await?;
        {
            let mut map = self
                .partitions
                .write()
                .map_err(|_| LogError::Corruption("partitions lock poisoned".to_owned()))?;
            map.retain(|(s, _), _| s != stream);
        }
        let dir = self.stream_dir(stream);
        if dir.exists() {
            std::fs::remove_dir_all(dir)?;
        }
        Ok(())
    }
}
