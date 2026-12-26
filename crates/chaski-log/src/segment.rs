//! Append-only segment files (`.seg`), sparse offset indexes (`.idx`),
//! timestamp indexes (`.tix`), crash recovery, retention, and key compaction.

pub mod fork;
mod index;
mod reserve;

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use bytes::Bytes;
use crc32fast::Hasher;
use tracing::{debug, error, warn};

use crate::error::{LogError, LogResult};
use crate::types::{CompactionStats, FsyncPolicy, LogRecord, PartitionStats, StoredRecord};
use index::{Index, OffsetIndexEntry, TimeIndexEntry};

/// 8-byte segment file magic header (`"CHASKILG"`).
const SEGMENT_MAGIC: [u8; 8] = *b"CHASKILG";
/// Current on-disk segment format version.
const SEGMENT_VERSION: u16 = 1;
/// Fixed segment file header size in bytes.
const SEGMENT_HEADER_LEN: usize = 32;
/// Fixed record envelope prefix size (excluding `record_len` + `crc32` = 8 bytes):
/// `flags(2) + position in batch(2) + term(8) + seq(8) + ts(8) + ttl(8) + deliver_at(8) + key_len(4) + hdr_len(4) + pay_len(4) = 56`.
const RECORD_META_LEN: usize = 56;
/// Maximum allowed single record frame size (64 MiB).
const MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;
/// Default segment roll threshold (64 MiB).
pub const DEFAULT_MAX_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
/// Unsynced bytes that may be written out while publishers wait for the next segment.
const MAX_CLOSING_SYNC: u64 = 4 * 1024 * 1024;
/// The same once publishers are slowed down, so that they catch up sooner.
const MAX_PACED_CLOSING_SYNC: u64 = 32 * 1024 * 1024;
/// Publishers slow down when a segment outgrows its limit this many times because the disk is
/// behind, at 1 GiB by default.
const PACED_SEGMENT_STRETCH: u64 = 16;
/// They stop until everything is synced at this many times the limit, 3 GiB by default.
const MAX_SEGMENT_STRETCH: u64 = 48;
/// Share of the disk's speed that slowed publishers get, in percent. The rest reduces the backlog.
const PACED_SHARE: u64 = 60;
/// Syncs below this size say little about the speed of the disk.
const MIN_MEASURED_SYNC: u64 = 16 * 1024 * 1024;
/// Assumed bytes per second when no sync was large enough to measure.
const DEFAULT_DISK_SPEED: u64 = 64 * 1024 * 1024;
/// Shorter waits are saved up, because timers are not that precise.
const MIN_PACE: Duration = Duration::from_millis(5);
/// Default sparse index interval in bytes.
pub const DEFAULT_INDEX_INTERVAL_BYTES: u64 = 4096;

/// Tuning parameters for [`PartitionLog`].
#[derive(Debug, Clone, Copy)]
pub struct SegmentOptions {
    /// Maximum bytes in a segment before rolling to a new `.seg` file.
    pub max_segment_bytes: u64,
    /// Bytes written between sparse `.idx`/`.tix` index checkpoints.
    pub index_interval_bytes: u64,
    /// Opens a segment that is damaged before intact records by dropping everything from the
    /// damage on, after saving those bytes. Off by default, because it loses acknowledged events.
    pub drop_damaged_records: bool,
    /// Zeroed space kept ahead of consecutive synced appends, which makes their syncs faster.
    /// `0` turns it off.
    pub reserve_bytes: u64,
}

impl Default for SegmentOptions {
    fn default() -> Self {
        Self {
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
            index_interval_bytes: DEFAULT_INDEX_INTERVAL_BYTES,
            drop_damaged_records: false,
            reserve_bytes: 1024 * 1024,
        }
    }
}

#[derive(Debug)]
struct Segment {
    /// Sequence of the first record, if there is one.
    first_sequence: Option<u64>,
    last_sequence: u64,
    min_timestamp_ns: i64,
    max_timestamp_ns: i64,
    record_count: u64,
    size_bytes: u64,
    bytes_since_index: u64,
    seg_path: PathBuf,
    idx_path: PathBuf,
    tix_path: PathBuf,
    index: Index,
}

/// Manages all segments (closed + active) for a single `(namespace, stream, partition)`.
#[derive(Debug)]
pub struct PartitionLog {
    dir: PathBuf,
    options: SegmentOptions,
    segments: Vec<Segment>,
    active_file: Option<File>,
    sync_file: Option<File>,
    /// Open handles of the active segment's index files, `None` if one could not be opened.
    active_index: Option<(File, File)>,
    next_sequence: u64,
    dirty_since_sync: bool,
    /// Counts unsynced appends, so a sync outside the lock knows whether it covered them all.
    unsynced_appends: u64,
    /// Bytes of the active file known to be synced.
    synced_to: u64,
    /// Bytes per second of the last large background sync.
    disk_speed: u64,
    /// Waiting time that slowed publishers have not served yet.
    owed: Duration,
    /// End of the zeros written ahead in the active file, `0` if there are none.
    reserved_until: u64,
    /// Synced appends since the last unsynced one.
    synced_streak: u8,
    /// The active file may hold bytes past `size_bytes` left by a failed append.
    torn: bool,
    /// Set when a sync failed. The kernel may have dropped the unsynced pages, so a later sync
    /// that succeeds proves nothing. Writes stay refused until the partition is reopened.
    fenced: bool,
    #[cfg(test)]
    fault: Option<Fault>,
}

/// Storage failure to inject into the next append.
#[cfg(test)]
#[derive(Debug, Clone, Copy)]
enum Fault {
    /// The device fills up after this many bytes.
    WriteAfter(usize),
    /// As above, and the partial write cannot be undone at once.
    WriteAfterWithoutRollback(usize),
    Sync,
}

/// A sync of the active segment that does not hold its partition.
#[derive(Debug)]
pub struct PendingSync {
    file: File,
    appends: u64,
    /// The segment and its size at the start.
    path: PathBuf,
    size: u64,
    started: Instant,
    #[cfg(test)]
    fail: bool,
}

/// A read of one segment that does not hold its partition. Records below `size` never change, and
/// the open file stays readable when retention or compaction replaces the segment.
#[derive(Debug)]
pub struct PendingRead {
    file: BufReader<File>,
    offset: u64,
    size: u64,
    /// The last record of the segment, and of the partition, at the start.
    pub last_sequence: u64,
    /// See `last_sequence`.
    pub end: u64,
}

impl PendingRead {
    /// Adds the records from `from_sequence` on to `results`. Returns whether a limit was reached.
    ///
    /// # Errors
    /// Returns [`LogError`] on I/O or record decoding errors.
    pub fn run(
        mut self,
        from_sequence: u64,
        max_records: usize,
        max_bytes: usize,
        results: &mut Vec<StoredRecord>,
        bytes: &mut usize,
    ) -> LogResult<bool> {
        while self.offset < self.size {
            if results.len() >= max_records {
                return Ok(true);
            }
            let Some((rec, consumed)) = read_next_record(&mut self.file)? else {
                break;
            };
            self.offset = self.offset.saturating_add(consumed);
            if rec.sequence < from_sequence {
                continue;
            }
            let rec_size = rec.key.len() + rec.headers.len() + rec.payload.len();
            if !results.is_empty() && bytes.saturating_add(rec_size) > max_bytes {
                return Ok(true);
            }
            *bytes = bytes.saturating_add(rec_size);
            results.push(rec);
        }
        Ok(results.len() >= max_records)
    }
}

impl PendingSync {
    /// Waits for the disk.
    ///
    /// # Errors
    /// Returns the sync error.
    pub fn run(&self) -> std::io::Result<()> {
        let _timer = crate::timing::FSYNC.start();
        #[cfg(test)]
        if self.fail {
            return Err(std::io::Error::other("injected sync failure"));
        }
        self.file.sync_data()
    }
}

impl PartitionLog {
    /// Opens an existing partition directory or creates a fresh one, performing
    /// crash recovery on any torn trailing records and rebuilding missing/corrupt indexes.
    ///
    /// # Errors
    /// Returns [`LogError`] on filesystem or unrecoverable header corruption errors.
    pub fn open(dir: PathBuf, options: SegmentOptions) -> LogResult<Self> {
        // A process may have stopped between the two directory renames.
        let backup = dir.with_extension("chaski-previous");
        if !dir.exists() && backup.join(".chaski-backup").is_file() {
            fs::rename(&backup, &dir)?;
        }
        fs::create_dir_all(&dir)?;

        let mut base_sequences = Vec::new();
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) == Some("seg")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                && let Ok(base_seq) = stem.parse::<u64>()
            {
                base_sequences.push(base_seq);
            }
        }
        base_sequences.sort_unstable();

        let mut segments = Vec::with_capacity(base_sequences.len());
        let mut max_seq = 0u64;

        let last_base = base_sequences.last().copied();
        for base_seq in base_sequences {
            let seg = recover_segment(&dir, base_seq, options, Some(base_seq) == last_base)?;
            if seg.last_sequence > max_seq {
                max_seq = seg.last_sequence;
            }
            segments.push(seg);
        }

        let active_file = if let Some(last) = segments.last() {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&last.seg_path)?;
            f.seek(SeekFrom::End(0))?;
            Some(f)
        } else {
            None
        };

        let active_index = segments.last().and_then(index::open_files);

        Ok(Self {
            dir,
            options,
            sync_file: segments
                .last()
                .map(|seg| OpenOptions::new().append(true).open(&seg.seg_path))
                .transpose()?,
            segments,
            active_file,
            active_index,
            next_sequence: max_seq.saturating_add(1),
            dirty_since_sync: false,
            unsynced_appends: 0,
            synced_to: 0,
            disk_speed: DEFAULT_DISK_SPEED,
            owed: Duration::ZERO,
            reserved_until: 0,
            synced_streak: 0,
            torn: false,
            fenced: false,
            #[cfg(test)]
            fault: None,
        })
    }

    /// Returns the next sequence number that will be assigned.
    #[must_use]
    pub const fn next_sequence(&self) -> u64 {
        self.next_sequence
    }

    /// Returns aggregate statistics for this partition.
    #[must_use]
    pub fn stats(&self) -> PartitionStats {
        let mut message_count = 0u64;
        let mut byte_size = 0u64;
        for seg in &self.segments {
            message_count = message_count.saturating_add(seg.record_count);
            byte_size = byte_size.saturating_add(seg.size_bytes);
        }
        PartitionStats {
            message_count,
            byte_size,
            next_sequence: self.next_sequence,
        }
    }

    /// Appends a batch of records with pre-assigned `(raft_term, first_sequence)`.
    ///
    /// A failed append leaves no trace: the bytes already written are removed, so the next
    /// append starts at a record boundary.
    ///
    /// # Errors
    /// Returns [`LogError`] on I/O failure or oversized records, and refuses every write after a
    /// failed sync until the partition is reopened.
    pub fn append_batch(
        &mut self,
        raft_term: u64,
        first_sequence: u64,
        fsync: FsyncPolicy,
        records: &[LogRecord],
    ) -> LogResult<u64> {
        if records.is_empty() {
            return Err(LogError::InvalidArgument(
                "cannot append empty batch".to_owned(),
            ));
        }

        self.ensure_writable()?;

        let append_timer = crate::timing::APPEND.start();
        let mut encoded_frames = Vec::with_capacity(records.len());
        let mut batch_bytes = 0u64;
        for (idx, rec) in records.iter().enumerate() {
            let seq = first_sequence.saturating_add(idx as u64);
            let frame = encode_record(raft_term, seq, idx, rec)?;
            batch_bytes = batch_bytes.saturating_add(frame.len() as u64);
            encoded_frames.push((seq, rec.timestamp_ns, frame));
        }

        if self.needs_roll(batch_bytes) {
            self.roll_segment(first_sequence, records[0].timestamp_ns)?;
        }

        if let Err(err) = self.reserve(batch_bytes, matches!(fsync, FsyncPolicy::Always)) {
            self.discard_partial_append();
            return Err(err);
        }
        if let Err(err) = self.write_batch(&encoded_frames) {
            self.discard_partial_append();
            return Err(err);
        }
        drop(append_timer);
        // Sync before publishing the records in memory: a failed batch must not become readable.
        match fsync {
            FsyncPolicy::Always => {
                if let Err(err) = self.sync_active() {
                    self.discard_partial_append();
                    return Err(err);
                }
            }
            FsyncPolicy::Interval { .. } | FsyncPolicy::Os => {
                self.dirty_since_sync = true;
                self.unsynced_appends = self.unsynced_appends.wrapping_add(1);
            }
        }

        let seg = self
            .segments
            .last_mut()
            .ok_or_else(|| LogError::Corruption("missing active segment metadata".to_owned()))?;

        let mut new_offset_entries = Vec::new();
        let mut new_time_entries = Vec::new();

        for (seq, ts_ns, frame) in &encoded_frames {
            let record_offset = seg.size_bytes;

            let frame_len = frame.len() as u64;
            seg.size_bytes = seg.size_bytes.saturating_add(frame_len);
            seg.record_count = seg.record_count.saturating_add(1);
            seg.last_sequence = *seq;
            if seg.record_count == 1 || *ts_ns < seg.min_timestamp_ns {
                seg.min_timestamp_ns = *ts_ns;
            }
            if seg.record_count == 1 || *ts_ns > seg.max_timestamp_ns {
                seg.max_timestamp_ns = *ts_ns;
            }

            seg.first_sequence.get_or_insert(*seq);
            if seg.record_count == 1 || seg.bytes_since_index >= self.options.index_interval_bytes {
                let off_entry = OffsetIndexEntry {
                    sequence: *seq,
                    offset: record_offset,
                };
                let time_entry = TimeIndexEntry {
                    timestamp_ns: seg.max_timestamp_ns,
                    sequence: *seq,
                };
                seg.index.push(off_entry, time_entry);
                new_offset_entries.push(off_entry);
                new_time_entries.push(time_entry);
                seg.bytes_since_index = 0;
            } else {
                seg.bytes_since_index = seg.bytes_since_index.saturating_add(frame_len);
            }
        }

        // The records are stored. Index files are rebuilt from the segment at open, so failing to
        // extend them must not report the append as failed.
        if !new_offset_entries.is_empty()
            && let Some(files) = self.active_index.as_mut()
            && let Err(err) = index::append(files, &new_offset_entries, &new_time_entries)
        {
            warn!(path = %seg.idx_path.display(), %err, "could not extend segment index files");
        }

        let last_seq = first_sequence.saturating_add((records.len() - 1) as u64);
        if last_seq >= self.next_sequence {
            self.next_sequence = last_seq.saturating_add(1);
        }

        Ok(last_seq)
    }

    /// Refuses writes after a failed sync and finishes undoing an earlier partial append.
    fn ensure_writable(&mut self) -> LogResult<()> {
        if self.fenced {
            return Err(LogError::Fenced);
        }
        if self.torn {
            self.rollback()?;
        }
        Ok(())
    }

    fn write_batch(&mut self, frames: &[(u64, i64, Vec<u8>)]) -> LogResult<()> {
        let file = self
            .active_file
            .as_mut()
            .ok_or_else(|| LogError::Corruption("missing active segment handle".to_owned()))?;
        #[cfg(test)]
        if let Some(Fault::WriteAfter(limit) | Fault::WriteAfterWithoutRollback(limit)) = self.fault
        {
            let bytes: Vec<u8> = frames.iter().flat_map(|(_, _, f)| f.clone()).collect();
            file.write_all(&bytes[..limit])?;
            return Err(std::io::Error::from(std::io::ErrorKind::StorageFull).into());
        }
        write_frames(file, frames)
    }

    /// Syncs the active segment, and stops accepting writes if that fails.
    fn sync_active(&mut self) -> LogResult<()> {
        let Some(file) = self.active_file.as_ref() else {
            return Ok(());
        };
        let _sync = crate::timing::FSYNC.start();
        // Keep the partition lock and synchronous completion semantics,
        // but let Tokio move unrelated tasks off this worker during fdatasync.
        let result = if tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
        {
            tokio::task::block_in_place(|| file.sync_data())
        } else {
            file.sync_data()
        };
        #[cfg(test)]
        let result = if matches!(self.fault, Some(Fault::Sync)) {
            Err(std::io::Error::other("injected sync failure"))
        } else {
            result
        };
        match result {
            Ok(()) => {
                self.dirty_since_sync = false;
                self.synced_to = self.segments.last().map_or(0, |seg| seg.size_bytes);
                Ok(())
            }
            Err(err) => {
                error!(dir = %self.dir.display(), %err, "sync failed; partition is now read-only");
                self.fenced = true;
                Err(LogError::Fenced)
            }
        }
    }

    /// Removes the bytes of a failed append, or leaves the removal to the next append.
    fn discard_partial_append(&mut self) {
        self.torn = true;
        #[cfg(test)]
        if matches!(self.fault, Some(Fault::WriteAfterWithoutRollback(_))) {
            return;
        }
        if let Err(err) = self.rollback() {
            error!(dir = %self.dir.display(), %err, "could not undo a partial append; will retry");
        }
    }

    fn rollback(&mut self) -> LogResult<()> {
        if let (Some(file), Some(seg)) = (self.active_file.as_mut(), self.segments.last()) {
            file.set_len(seg.size_bytes)?;
            file.seek(SeekFrom::Start(seg.size_bytes))?;
        }
        self.reserved_until = 0;
        self.torn = false;
        Ok(())
    }

    /// Flushes any dirty writes to disk via `sync_data()`.
    ///
    /// # Errors
    /// Returns [`LogError::Fenced`] if `sync_data` fails now or has failed before.
    pub fn sync_if_dirty(&mut self) -> LogResult<()> {
        if self.fenced {
            return Err(LogError::Fenced);
        }
        if self.dirty_since_sync {
            self.ensure_writable()?;
            self.sync_active()?;
        }
        Ok(())
    }

    /// Whether `batch_bytes` more bytes belong in a new segment.
    fn needs_roll(&self, batch_bytes: u64) -> bool {
        self.segments.last().is_none_or(|seg| {
            let size = seg.size_bytes.saturating_add(batch_bytes);
            // Closing a segment syncs it while publishers wait. Under load that waits for the
            // background sync to catch up, up to a limit.
            let limit = self.options.max_segment_bytes;
            let small = if self.is_paced(seg) {
                MAX_PACED_CLOSING_SYNC
            } else {
                MAX_CLOSING_SYNC
            };
            let quick =
                !self.dirty_since_sync || seg.size_bytes.saturating_sub(self.synced_to) <= small;
            seg.size_bytes > SEGMENT_HEADER_LEN as u64
                && size > limit
                && (quick || size > limit.saturating_mul(MAX_SEGMENT_STRETCH))
        })
    }

    fn is_paced(&self, active: &Segment) -> bool {
        let limit = self.options.max_segment_bytes;
        active.size_bytes > limit.saturating_mul(PACED_SEGMENT_STRETCH)
    }

    /// How long the next publisher, with `bytes`, has to hold this partition before it appends, so
    /// that the disk catches up and no long stop is needed.
    pub fn pace(&mut self, bytes: u64) -> Option<Duration> {
        if !self.dirty_since_sync || !self.segments.last().is_some_and(|s| self.is_paced(s)) {
            self.owed = Duration::ZERO;
            return None;
        }
        let speed = (self.disk_speed / 100).saturating_mul(PACED_SHARE).max(1);
        let micros = bytes.saturating_mul(1_000_000) / speed;
        self.owed += Duration::from_micros(micros);
        (self.owed >= MIN_PACE).then(|| std::mem::take(&mut self.owed))
    }

    /// Prepares a sync that runs without holding this partition, so appends go on meanwhile. Pass
    /// the outcome to [`Self::finish_sync`]. Returns `None` if everything is synced.
    ///
    /// # Errors
    /// Returns [`LogError::Fenced`] after an earlier failed sync, or I/O errors.
    pub fn begin_sync(&mut self) -> LogResult<Option<PendingSync>> {
        if self.fenced {
            return Err(LogError::Fenced);
        }
        if !self.dirty_since_sync {
            return Ok(None);
        }
        let active = self
            .segments
            .last()
            .ok_or_else(|| LogError::Corruption("missing active segment metadata".into()))?;
        // Keep an independent writeback error cursor open before the first append.
        let file = self
            .sync_file
            .as_ref()
            .ok_or_else(|| LogError::Corruption("missing sync handle".into()))?
            .try_clone()?;
        Ok(Some(PendingSync {
            file,
            appends: self.unsynced_appends,
            path: active.seg_path.clone(),
            size: active.size_bytes,
            started: Instant::now(),
            #[cfg(test)]
            fail: matches!(self.fault, Some(Fault::Sync)),
        }))
    }

    /// Records the outcome of a [`PendingSync`].
    ///
    /// # Errors
    /// Returns [`LogError::Fenced`] if the sync failed. The partition then refuses writes.
    pub fn finish_sync(
        &mut self,
        sync: &PendingSync,
        outcome: std::io::Result<()>,
    ) -> LogResult<()> {
        match outcome {
            Ok(()) => {
                if self.unsynced_appends == sync.appends {
                    self.dirty_since_sync = false;
                }
                if self
                    .segments
                    .last()
                    .is_some_and(|s| s.seg_path == sync.path)
                {
                    let bytes = sync.size.saturating_sub(self.synced_to);
                    if bytes >= MIN_MEASURED_SYNC {
                        let micros = sync.started.elapsed().as_micros().max(1);
                        let speed = u128::from(bytes) * 1_000_000 / micros;
                        self.disk_speed = u64::try_from(speed).unwrap_or(u64::MAX).max(1);
                    }
                    self.synced_to = self.synced_to.max(sync.size);
                }
                Ok(())
            }
            Err(err) => {
                self.fenced = true;
                error!(dir = %self.dir.display(), %err, "background sync failed; partition refuses writes");
                Err(LogError::Fenced)
            }
        }
    }

    /// Reads records starting at `from_sequence` (inclusive), bounded by `max_records` and `max_bytes`.
    ///
    /// # Errors
    /// Returns [`LogError`] on I/O or record decoding errors.
    pub fn read(
        &self,
        from_sequence: u64,
        max_records: usize,
        max_bytes: usize,
    ) -> LogResult<Vec<StoredRecord>> {
        if max_records == 0 {
            return Ok(Vec::new());
        }
        let mut results = Vec::new();
        let mut bytes = 0;
        let mut next = from_sequence;
        while let Some(part) = self.begin_read(next)? {
            next = part.last_sequence + 1;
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

    /// Prepares to read the first segment that has `from_sequence` or a later record.
    ///
    /// # Errors
    /// Returns [`LogError`] if the segment cannot be opened.
    pub fn begin_read(&self, from_sequence: u64) -> LogResult<Option<PendingRead>> {
        let mut segments = self.segments.iter();
        let Some(seg) = segments.find(|s| s.record_count > 0 && s.last_sequence >= from_sequence)
        else {
            return Ok(None);
        };
        let mut file = File::open(&seg.seg_path)?;
        let offset = seg.start_offset(&mut file, from_sequence);
        file.seek(SeekFrom::Start(offset))?;
        Ok(Some(PendingRead {
            file: BufReader::new(file),
            offset,
            size: seg.size_bytes,
            last_sequence: seg.last_sequence,
            end: self.next_sequence - 1,
        }))
    }

    /// Reads records with `timestamp_ns >= from_timestamp_ns`, up to `max_records`.
    ///
    /// # Errors
    /// Returns [`LogError`] on I/O or record decoding errors.
    pub fn read_by_timestamp(
        &self,
        from_timestamp_ns: i64,
        max_records: usize,
    ) -> LogResult<Vec<StoredRecord>> {
        if max_records == 0 || self.segments.is_empty() {
            return Ok(Vec::new());
        }

        let mut results = Vec::new();
        for seg in &self.segments {
            if seg.record_count == 0 || seg.max_timestamp_ns < from_timestamp_ns {
                continue;
            }

            let mut file = File::open(&seg.seg_path)?;
            let start_offset = seg.start_offset_by_time(&mut file, from_timestamp_ns);
            file.seek(SeekFrom::Start(start_offset))?;

            let mut offset = start_offset;
            while offset < seg.size_bytes && results.len() < max_records {
                let Some((rec, consumed)) = read_next_record(&mut file)? else {
                    break;
                };
                offset = offset.saturating_add(consumed);

                if rec.timestamp_ns >= from_timestamp_ns {
                    results.push(rec);
                }
            }

            if results.len() >= max_records {
                break;
            }
        }

        Ok(results)
    }

    /// Drops closed segments that violate age- or size-based retention policies.
    ///
    /// # Errors
    /// Returns [`LogError::Io`] if segment deletion fails.
    pub fn enforce_retention(
        &mut self,
        now_ns: i64,
        max_age_ms: u64,
        max_bytes: u64,
    ) -> LogResult<CompactionStats> {
        self.ensure_writable()?;
        let mut stats = CompactionStats::default();
        if self.segments.is_empty() {
            return Ok(stats);
        }

        let age_cutoff_ns = if max_age_ms > 0 {
            let retention_window_ns =
                i64::try_from(max_age_ms.saturating_mul(1_000_000)).unwrap_or(i64::MAX);
            Some(now_ns.saturating_sub(retention_window_ns))
        } else {
            None
        };

        // Seal an expired tail even on idle streams. Its successor persists
        // the high watermark when no records survive the sweep.
        if self.segments.last().is_some_and(|seg| {
            seg.record_count > 0
                && (age_cutoff_ns.is_some_and(|cutoff| seg.max_timestamp_ns < cutoff)
                    || (max_bytes > 0 && seg.size_bytes > max_bytes))
        }) {
            self.roll_segment(self.next_sequence, now_ns)?;
        }
        let mut total_bytes: u64 = self.segments.iter().map(|s| s.size_bytes).sum();
        let mut keep_from = 0usize;

        // Never drop the active (last) segment during retention sweeps.
        while keep_from + 1 < self.segments.len() {
            let seg = &self.segments[keep_from];
            let expired_by_age = age_cutoff_ns.is_some_and(|cutoff| seg.max_timestamp_ns < cutoff);
            let exceeds_size = max_bytes > 0 && total_bytes > max_bytes;

            if expired_by_age || exceeds_size {
                stats.records_removed = stats.records_removed.saturating_add(seg.record_count);
                stats.bytes_reclaimed = stats.bytes_reclaimed.saturating_add(seg.size_bytes);
                total_bytes = total_bytes.saturating_sub(seg.size_bytes);
                remove_segment_files(seg)?;
                keep_from += 1;
            } else {
                break;
            }
        }

        if keep_from > 0 {
            self.segments.drain(0..keep_from);
        }

        Ok(stats)
    }

    /// Compacts all segments by retaining only the latest record per non-empty key.
    /// Records with empty keys are preserved as-is. Records with a non-empty key and
    /// empty payload act as tombstones and remove the key from the compacted output.
    ///
    /// # Errors
    /// Returns [`LogError`] on I/O or decoding failure.
    pub fn compact_by_key(&mut self) -> LogResult<CompactionStats> {
        if self.segments.is_empty() {
            return Ok(CompactionStats::default());
        }

        self.ensure_writable()?;

        let before_records: u64 = self.segments.iter().map(|s| s.record_count).sum();
        let before_bytes: u64 = self.segments.iter().map(|s| s.size_bytes).sum();

        let all_records = self.read(0, usize::MAX, usize::MAX)?;
        if all_records.is_empty() {
            return Ok(CompactionStats::default());
        }

        let mut latest_seq_by_key: HashMap<Bytes, u64> = HashMap::new();
        for rec in &all_records {
            if !rec.key.is_empty() {
                latest_seq_by_key.insert(rec.key.clone(), rec.sequence);
            }
        }

        let kept: Vec<StoredRecord> = all_records
            .into_iter()
            .filter(|rec| {
                if rec.key.is_empty() {
                    true
                } else {
                    latest_seq_by_key.get(&rec.key) == Some(&rec.sequence)
                        && !rec.payload.is_empty()
                }
            })
            .collect();

        if kept.len() as u64 == before_records {
            return Ok(CompactionStats::default());
        }
        self.sync_if_dirty()?;
        let backup = self.dir.with_extension("chaski-previous");
        if backup.join(".chaski-backup").is_file() {
            fs::remove_dir_all(&backup)?;
        }
        let stage = self.dir.join(".chaski-stage");
        if stage.exists() {
            fs::remove_dir_all(&stage)?;
        }
        let mut replacement = Self::open(stage, self.options)?;
        for rec in kept {
            let input = LogRecord {
                key: rec.key,
                headers: rec.headers,
                payload: rec.payload,
                timestamp_ns: rec.timestamp_ns,
                ttl_ms: rec.ttl_ms,
                deliver_at_ns: rec.deliver_at_ns,
            };
            replacement.append_batch(rec.raft_term, rec.sequence, FsyncPolicy::Os, &[input])?;
        }
        if replacement.next_sequence < self.next_sequence {
            replacement.roll_segment(self.next_sequence, 0)?;
        }
        replacement.sync_if_dirty()?;
        drop(replacement);
        File::create(self.dir.join(".chaski-backup"))?.sync_all()?;
        fs::rename(&self.dir, &backup)?;
        if let Err(err) = fs::rename(backup.join(".chaski-stage"), &self.dir) {
            fs::rename(&backup, &self.dir)?;
            return Err(err.into());
        }
        *self = Self::open(self.dir.clone(), self.options)?;
        fs::remove_dir_all(backup)?;

        let after_records: u64 = self.segments.iter().map(|s| s.record_count).sum();
        let after_bytes: u64 = self.segments.iter().map(|s| s.size_bytes).sum();

        Ok(CompactionStats {
            records_removed: before_records.saturating_sub(after_records),
            bytes_reclaimed: before_bytes.saturating_sub(after_bytes),
        })
    }

    fn roll_segment(&mut self, base_sequence: u64, created_at_ns: i64) -> LogResult<()> {
        self.ensure_writable()?;
        self.close_segment()?;
        self.sync_if_dirty()?;

        let (seg_path, idx_path, tix_path) = segment_paths(&self.dir, base_sequence);
        // Written aside and renamed, so a full disk or a crash cannot leave a partial header.
        let staging = seg_path.with_extension("pending");
        let file = match create_segment_file(&staging, base_sequence, created_at_ns)
            .and_then(|file| Ok(fs::rename(&staging, &seg_path).map(|()| file)?))
        {
            Ok(file) => file,
            Err(err) => {
                let _ = fs::remove_file(&staging);
                return Err(err);
            }
        };
        #[cfg(unix)]
        if let Err(err) = File::open(&self.dir).and_then(|dir| dir.sync_all()) {
            error!(dir = %self.dir.display(), %err, "directory sync failed; partition is now read-only");
            self.fenced = true;
            return Err(LogError::Fenced);
        }

        // Start from empty index files; they are rebuilt from the segment at open.
        for path in [&idx_path, &tix_path] {
            if let Err(err) = File::create(path) {
                warn!(path = %path.display(), %err, "could not create segment index file");
            }
        }

        let seg = Segment {
            first_sequence: None,
            last_sequence: base_sequence.saturating_sub(1),
            min_timestamp_ns: created_at_ns,
            max_timestamp_ns: created_at_ns,
            record_count: 0,
            size_bytes: SEGMENT_HEADER_LEN as u64,
            bytes_since_index: 0,
            seg_path,
            idx_path,
            tix_path,
            index: Index::new(),
        };

        self.sync_file = Some(
            OpenOptions::new()
                .append(true)
                .open(&seg.seg_path)
                .inspect_err(|_| self.fenced = true)?,
        );
        self.active_index = index::open_files(&seg);
        if let Some(closed) = self.segments.last_mut() {
            closed.release_index();
        }
        self.segments.push(seg);
        self.synced_to = 0;
        self.active_file = Some(file);
        Ok(())
    }
}

fn create_segment_file(path: &Path, base_sequence: u64, created_at_ns: i64) -> LogResult<File> {
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(path)?;
    file.write_all(&encode_segment_header(base_sequence, created_at_ns))?;
    let _sync = crate::timing::FSYNC.start();
    file.sync_data()?;
    Ok(file)
}

fn segment_paths(dir: &Path, base_sequence: u64) -> (PathBuf, PathBuf, PathBuf) {
    let stem = format!("{base_sequence:020}");
    (
        dir.join(format!("{stem}.seg")),
        dir.join(format!("{stem}.idx")),
        dir.join(format!("{stem}.tix")),
    )
}

fn remove_segment_files(seg: &Segment) -> LogResult<()> {
    for path in [&seg.seg_path, &seg.idx_path, &seg.tix_path] {
        if path.exists() {
            fs::remove_file(path)?;
        }
    }
    Ok(())
}

fn encode_segment_header(base_sequence: u64, created_at_ns: i64) -> [u8; SEGMENT_HEADER_LEN] {
    let mut buf = [0u8; SEGMENT_HEADER_LEN];
    buf[0..8].copy_from_slice(&SEGMENT_MAGIC);
    buf[8..10].copy_from_slice(&SEGMENT_VERSION.to_le_bytes());
    buf[10..12].copy_from_slice(&0u16.to_le_bytes()); // flags
    buf[12..20].copy_from_slice(&base_sequence.to_le_bytes());
    buf[20..28].copy_from_slice(&created_at_ns.to_le_bytes());

    let mut hasher = Hasher::new();
    hasher.update(&buf[0..28]);
    let crc = hasher.finalize();
    buf[28..32].copy_from_slice(&crc.to_le_bytes());
    buf
}

fn decode_segment_header(buf: &[u8; SEGMENT_HEADER_LEN]) -> LogResult<(u64, i64)> {
    if buf[0..8] != SEGMENT_MAGIC {
        return Err(LogError::Corruption("invalid segment magic".to_owned()));
    }
    let version = u16::from_le_bytes([buf[8], buf[9]]);
    if version != SEGMENT_VERSION {
        return Err(LogError::Corruption(format!(
            "unsupported segment version {version}"
        )));
    }
    let stored_crc = u32::from_le_bytes([buf[28], buf[29], buf[30], buf[31]]);
    let mut hasher = Hasher::new();
    hasher.update(&buf[0..28]);
    let computed_crc = hasher.finalize();
    if stored_crc != computed_crc {
        return Err(LogError::Corruption(
            "segment header CRC mismatch".to_owned(),
        ));
    }

    let base_seq = u64::from_le_bytes(
        buf[12..20]
            .try_into()
            .map_err(|_| LogError::Corruption("header slice".to_owned()))?,
    );
    let created_at_ns = i64::from_le_bytes(
        buf[20..28]
            .try_into()
            .map_err(|_| LogError::Corruption("header slice".to_owned()))?,
    );
    Ok((base_seq, created_at_ns))
}

/// `position` is the place of the record in its batch. Recovery uses it to recognize the parts of
/// a batch that was still being written.
fn encode_record(
    raft_term: u64,
    sequence: u64,
    position: usize,
    rec: &LogRecord,
) -> LogResult<Vec<u8>> {
    let body_len = RECORD_META_LEN + rec.key.len() + rec.headers.len() + rec.payload.len();
    if body_len > MAX_RECORD_BYTES {
        return Err(LogError::RecordTooLarge {
            size: body_len,
            max: MAX_RECORD_BYTES,
        });
    }

    let body_len_u32 = u32::try_from(body_len).map_err(|_| LogError::RecordTooLarge {
        size: body_len,
        max: MAX_RECORD_BYTES,
    })?;
    let key_len_u32 = u32::try_from(rec.key.len()).map_err(|_| LogError::RecordTooLarge {
        size: rec.key.len(),
        max: MAX_RECORD_BYTES,
    })?;
    let hdr_len_u32 = u32::try_from(rec.headers.len()).map_err(|_| LogError::RecordTooLarge {
        size: rec.headers.len(),
        max: MAX_RECORD_BYTES,
    })?;
    let pay_len_u32 = u32::try_from(rec.payload.len()).map_err(|_| LogError::RecordTooLarge {
        size: rec.payload.len(),
        max: MAX_RECORD_BYTES,
    })?;

    let mut frame = Vec::with_capacity(8 + body_len);
    frame.extend_from_slice(&body_len_u32.to_le_bytes());
    frame.extend_from_slice(&0u32.to_le_bytes()); // placeholder for CRC32

    let body_start = frame.len();
    frame.extend_from_slice(&0u16.to_le_bytes()); // flags
    let position = u16::try_from(position).unwrap_or(u16::MAX);
    frame.extend_from_slice(&position.to_le_bytes());
    frame.extend_from_slice(&raft_term.to_le_bytes());
    frame.extend_from_slice(&sequence.to_le_bytes());
    frame.extend_from_slice(&rec.timestamp_ns.to_le_bytes());
    frame.extend_from_slice(&rec.ttl_ms.to_le_bytes());
    frame.extend_from_slice(&rec.deliver_at_ns.to_le_bytes());
    frame.extend_from_slice(&key_len_u32.to_le_bytes());
    frame.extend_from_slice(&hdr_len_u32.to_le_bytes());
    frame.extend_from_slice(&pay_len_u32.to_le_bytes());
    frame.extend_from_slice(&rec.key);
    frame.extend_from_slice(&rec.headers);
    frame.extend_from_slice(&rec.payload);

    let mut hasher = Hasher::new();
    hasher.update(&frame[body_start..]);
    let crc = hasher.finalize();
    frame[4..8].copy_from_slice(&crc.to_le_bytes());

    Ok(frame)
}

/// Attempts to decode the next record from `file`.
/// Returns `Ok(None)` on clean EOF, `Err(LogError::Corruption(_))` on truncated/corrupt frame.
fn read_next_record(file: &mut impl Read) -> LogResult<Option<(StoredRecord, u64)>> {
    let mut prefix = [0u8; 8];
    let mut read_total = 0usize;
    while read_total < prefix.len() {
        let n = file.read(&mut prefix[read_total..])?;
        if n == 0 {
            if read_total == 0 {
                return Ok(None);
            }
            return Err(LogError::Corruption(
                "truncated record length prefix".to_owned(),
            ));
        }
        read_total += n;
    }

    let body_len = u32::from_le_bytes([prefix[0], prefix[1], prefix[2], prefix[3]]) as usize;
    let stored_crc = u32::from_le_bytes([prefix[4], prefix[5], prefix[6], prefix[7]]);

    if !(RECORD_META_LEN..=MAX_RECORD_BYTES).contains(&body_len) {
        return Err(LogError::Corruption(format!(
            "invalid record length {body_len}"
        )));
    }

    let mut body = vec![0u8; body_len];
    if let Err(err) = file.read_exact(&mut body) {
        if err.kind() == std::io::ErrorKind::UnexpectedEof {
            return Err(LogError::Corruption("truncated record body".to_owned()));
        }
        return Err(LogError::Io(err));
    }

    let mut hasher = Hasher::new();
    hasher.update(&body);
    let computed_crc = hasher.finalize();
    if stored_crc != computed_crc {
        return Err(LogError::Corruption(format!(
            "record CRC mismatch: stored={stored_crc:#x}, computed={computed_crc:#x}"
        )));
    }

    let raft_term = read_u64_le(&body[4..12])?;
    let sequence = read_u64_le(&body[12..20])?;
    let timestamp_ns = read_i64_le(&body[20..28])?;
    let ttl_ms = read_u64_le(&body[28..36])?;
    let deliver_at_ns = read_i64_le(&body[36..44])?;
    let key_len = read_u32_le(&body[44..48])? as usize;
    let hdr_len = read_u32_le(&body[48..52])? as usize;
    let pay_len = read_u32_le(&body[52..56])? as usize;

    if RECORD_META_LEN + key_len + hdr_len + pay_len != body_len {
        return Err(LogError::Corruption(
            "record field lengths do not match frame length".to_owned(),
        ));
    }

    let key_start = RECORD_META_LEN;
    let hdr_start = key_start + key_len;
    let pay_start = hdr_start + hdr_len;

    let record = StoredRecord {
        raft_term,
        sequence,
        timestamp_ns,
        ttl_ms,
        deliver_at_ns,
        key: Bytes::copy_from_slice(&body[key_start..hdr_start]),
        headers: Bytes::copy_from_slice(&body[hdr_start..pay_start]),
        payload: Bytes::copy_from_slice(&body[pay_start..pay_start + pay_len]),
    };

    Ok(Some((record, (8 + body_len) as u64)))
}

/// Checks the header and returns the creation time.
fn recover_segment_header(
    file: &mut File,
    seg_path: &Path,
    base_sequence: u64,
    may_be_new: bool,
) -> LogResult<i64> {
    let mut header_buf = [0u8; SEGMENT_HEADER_LEN];
    if file.metadata()?.len() < SEGMENT_HEADER_LEN as u64 {
        if !may_be_new {
            return Err(LogError::Corruption(format!(
                "{} lost its contents, and later segments exist. Restore it from a copy",
                seg_path.display()
            )));
        }
        // The process stopped while creating the segment, so it holds no records. The file name
        // still carries the base sequence.
        warn!(path = %seg_path.display(), "crash recovery: rewriting partial segment header");
        file.set_len(0)?;
        file.write_all(&encode_segment_header(base_sequence, 0))?;
        file.sync_data()?;
        file.rewind()?;
    }
    file.read_exact(&mut header_buf)?;
    let (header_base_seq, created_at_ns) = decode_segment_header(&header_buf)?;
    if header_base_seq != base_sequence {
        return Err(LogError::Corruption(format!(
            "segment filename base_seq {base_sequence} != header {header_base_seq}"
        )));
    }
    Ok(created_at_ns)
}

#[allow(clippy::too_many_lines)]
fn recover_segment(
    dir: &Path,
    base_sequence: u64,
    options: SegmentOptions,
    is_last: bool,
) -> LogResult<Segment> {
    let (seg_path, idx_path, tix_path) = segment_paths(dir, base_sequence);
    let mut file = OpenOptions::new().read(true).write(true).open(&seg_path)?;

    let created_at_ns = recover_segment_header(
        &mut file,
        &seg_path,
        base_sequence,
        is_last || options.drop_damaged_records,
    )?;
    let file_len = file.metadata()?.len();
    let mut offset = SEGMENT_HEADER_LEN as u64;
    let mut last_valid_offset = offset;
    let mut record_count = 0u64;
    let mut last_sequence = base_sequence.saturating_sub(1);
    let mut min_timestamp_ns = created_at_ns;
    let mut max_timestamp_ns = created_at_ns;
    let mut offset_index = Vec::new();
    let mut time_index = Vec::new();
    let mut bytes_since_index = 0u64;

    while offset < file_len {
        match read_next_record(&mut file) {
            Ok(Some((rec, consumed))) => {
                if offset_index.is_empty() || bytes_since_index >= options.index_interval_bytes {
                    offset_index.push(OffsetIndexEntry {
                        sequence: rec.sequence,
                        offset,
                    });
                    time_index.push(TimeIndexEntry {
                        timestamp_ns: if record_count == 0 {
                            rec.timestamp_ns
                        } else {
                            max_timestamp_ns.max(rec.timestamp_ns)
                        },
                        sequence: rec.sequence,
                    });
                    bytes_since_index = 0;
                } else {
                    bytes_since_index = bytes_since_index.saturating_add(consumed);
                }

                record_count = record_count.saturating_add(1);
                last_sequence = rec.sequence;
                if record_count == 1 || rec.timestamp_ns < min_timestamp_ns {
                    min_timestamp_ns = rec.timestamp_ns;
                }
                if record_count == 1 || rec.timestamp_ns > max_timestamp_ns {
                    max_timestamp_ns = rec.timestamp_ns;
                }

                offset = offset.saturating_add(consumed);
                last_valid_offset = offset;
            }
            Ok(None) => break,
            Err(LogError::Corruption(reason)) => {
                let mut tail = Vec::new();
                file.seek(SeekFrom::Start(last_valid_offset))?;
                file.read_to_end(&mut tail)?;
                // Only the end of the last segment can be an append cut short by a crash.
                if (!is_last || has_intact_record(&tail, last_sequence)?)
                    && !options.drop_damaged_records
                {
                    return Err(LogError::Corruption(format!(
                        "{} is damaged at byte {last_valid_offset} ({reason}) and events may \
                         follow. Nothing was changed. Restore it from a copy, or set \
                         CHASKI_DROP_DAMAGED_RECORDS=true to set the rest aside",
                        seg_path.display()
                    )));
                }
                let only_zeros = tail.iter().all(|&b| b == 0);
                // A complete record with a bad checksum may have been acknowledged, so its bytes
                // are kept. An incomplete one must not stop a broker on a full disk.
                if !only_zeros {
                    match set_aside(&seg_path, last_valid_offset, &tail) {
                        Ok(copy) => error!(copy = %copy.display(), "damaged log bytes set aside"),
                        Err(err) if is_last && reason.starts_with("truncated record ") => {
                            warn!(%err, "incomplete last record dropped without a copy");
                        }
                        Err(err) => return Err(err.into()),
                    }
                }
                if !only_zeros {
                    warn!(
                        path = %seg_path.display(),
                        truncate_to = last_valid_offset,
                        original_len = file_len,
                        reason = %reason,
                        "crash recovery: truncating torn trailing record"
                    );
                }
                file.set_len(last_valid_offset)?;
                {
                    let _sync = crate::timing::FSYNC.start();
                    file.sync_data()?;
                }
                break;
            }
            Err(other) => return Err(other),
        }
    }

    // A process restart can still see unsynced pages from its predecessor.
    file.sync_data()?;

    // Reconcile index files from recovered segment truth.
    // A full disk must not keep the broker from starting.
    if let Err(err) = index::rewrite(&idx_path, &tix_path, &offset_index, &time_index) {
        warn!(path = %idx_path.display(), %err, "could not rewrite segment index files");
    }

    debug!(
        path = %seg_path.display(),
        records = record_count,
        bytes = last_valid_offset,
        "recovered segment"
    );

    let mut segment = Segment {
        first_sequence: offset_index.first().map(|e| e.sequence),
        last_sequence,
        min_timestamp_ns,
        max_timestamp_ns,
        record_count,
        size_bytes: last_valid_offset,
        bytes_since_index,
        seg_path,
        idx_path,
        tix_path,
        index: Index::Memory {
            offsets: offset_index,
            times: time_index,
        },
    };
    if !is_last {
        segment.release_index();
    }
    Ok(segment)
}

/// Stores the bytes cut from a segment next to it, without replacing an earlier copy.
fn set_aside(seg_path: &Path, offset: u64, bytes: &[u8]) -> std::io::Result<PathBuf> {
    let mut copy = seg_path.with_extension(format!("damaged-{offset}"));
    let mut n = 1;
    while copy.exists() {
        n += 1;
        copy.set_extension(format!("damaged-{offset}-{n}"));
    }
    let mut out = File::create_new(&copy)?;
    let saved = out.write_all(bytes).and_then(|()| out.sync_all());
    if saved.is_err() {
        // A partial copy is no use and would hold space on a full disk.
        let _ = fs::remove_file(&copy);
    }
    saved.map(|()| copy)
}

/// Whether a complete record newer than `after_sequence` starts anywhere past the first byte.
///
/// Scans every byte, because damage can hide where the next record starts. Data made of many
/// overlapping record headers would take minutes to check, so past a limit it counts as a match,
/// which leaves the file unchanged.
fn has_intact_record(tail: &[u8], after_sequence: u64) -> LogResult<bool> {
    let reserved = reserve::was_reserved(tail);
    let mut hashing_left = tail.len().saturating_mul(16);
    for start in 1..tail.len().saturating_sub(8 + RECORD_META_LEN - 1) {
        let frame = &tail[start..];
        let body_len = read_u32_le(&frame[..4])? as usize;
        if !(RECORD_META_LEN..=MAX_RECORD_BYTES).contains(&body_len) || frame.len() < 8 + body_len {
            continue;
        }
        let body = &frame[8..8 + body_len];
        let fields = [44, 48, 52].iter().try_fold(RECORD_META_LEN, |sum, &at| {
            Ok::<_, LogError>(sum + read_u32_le(&body[at..at + 4])? as usize)
        })?;
        if fields != body_len || read_u64_le(&body[12..20])? <= after_sequence {
            continue;
        }
        if body_len > hashing_left {
            return Ok(true);
        }
        hashing_left -= body_len;
        if crc32fast::hash(body) != read_u32_le(&frame[4..8])? {
            continue;
        }
        // Each synced batch is on disk before the next one starts, so only the last can have
        // holes. Its other records were never acknowledged either.
        let position = u64::from(u16::from_le_bytes([body[2], body[3]]));
        let sequence = read_u64_le(&body[12..20])?;
        if !(reserved && position > 0 && sequence.saturating_sub(position) <= after_sequence + 1) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn read_u32_le(slice: &[u8]) -> LogResult<u32> {
    let arr: [u8; 4] = slice
        .try_into()
        .map_err(|_| LogError::Corruption("u32 slice".to_owned()))?;
    Ok(u32::from_le_bytes(arr))
}

fn read_u64_le(slice: &[u8]) -> LogResult<u64> {
    let arr: [u8; 8] = slice
        .try_into()
        .map_err(|_| LogError::Corruption("u64 slice".to_owned()))?;
    Ok(u64::from_le_bytes(arr))
}

fn read_i64_le(slice: &[u8]) -> LogResult<i64> {
    let arr: [u8; 8] = slice
        .try_into()
        .map_err(|_| LogError::Corruption("i64 slice".to_owned()))?;
    Ok(i64::from_le_bytes(arr))
}

fn write_frames(file: &mut impl Write, encoded_frames: &[(u64, i64, Vec<u8>)]) -> LogResult<()> {
    // Keep the single-frame fast path. Batch writes use bounded scatter/gather
    // without copying payloads or assuming that a write consumes every slice.
    if encoded_frames.len() == 1 {
        file.write_all(&encoded_frames[0].2)?;
    } else {
        for chunk in encoded_frames.chunks(64) {
            let mut slices: Vec<_> = chunk
                .iter()
                .map(|(_, _, frame)| std::io::IoSlice::new(frame))
                .collect();
            let mut remaining = slices.as_mut_slice();
            while !remaining.is_empty() {
                match file.write_vectored(remaining) {
                    Ok(0) => {
                        return Err(std::io::Error::from(std::io::ErrorKind::WriteZero).into());
                    }
                    Ok(n) => std::io::IoSlice::advance_slices(&mut remaining, n),
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod frame_tests {
    use super::*;

    #[test]
    fn short_writes_preserve_frames_across_chunks() -> LogResult<()> {
        struct Short(Vec<u8>, bool);
        impl Write for Short {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                if std::mem::take(&mut self.1) {
                    return Err(std::io::ErrorKind::Interrupted.into());
                }
                let n = buf.len().min(2);
                self.0.extend_from_slice(&buf[..n]);
                Ok(n)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let frames: Vec<_> = (0..131u8).map(|n| (u64::from(n), 0, vec![n; 5])).collect();
        let mut out = Short(Vec::new(), true);
        write_frames(&mut out, &frames)?;
        assert_eq!(out.0, (0..131u8).flat_map(|n| [n; 5]).collect::<Vec<_>>());
        let mut small = [0u8; 2];
        let mut sink = small.as_mut_slice();
        assert!(write_frames(&mut sink, &frames).is_err());
        Ok(())
    }
}

#[cfg(test)]
mod storage_failure_tests {
    use super::*;

    fn records(payloads: &[&str]) -> Vec<LogRecord> {
        payloads
            .iter()
            .map(|p| LogRecord {
                key: Bytes::new(),
                headers: Bytes::new(),
                payload: Bytes::copy_from_slice(p.as_bytes()),
                timestamp_ns: 1,
                ttl_ms: 0,
                deliver_at_ns: 0,
            })
            .collect()
    }

    fn payloads(log: &PartitionLog) -> LogResult<Vec<Bytes>> {
        Ok(log
            .read(0, 100, usize::MAX)?
            .into_iter()
            .map(|r| r.payload)
            .collect())
    }

    #[test]
    fn a_partial_append_leaves_no_trace() -> LogResult<()> {
        // One frame is 64 bytes plus the payload: cut inside a length prefix, inside a body, and
        // after the whole first record of a batch.
        for (batch, cut) in [(&["lost"][..], 3), (&["lost"], 40), (&["lost", "lost"], 90)] {
            for fault in [
                Fault::WriteAfter(cut),
                Fault::WriteAfterWithoutRollback(cut),
            ] {
                for fsync in [FsyncPolicy::Always, FsyncPolicy::Os] {
                    let dir = tempfile::tempdir()?;
                    let path = dir.path().join("p");
                    let mut log = PartitionLog::open(path.clone(), SegmentOptions::default())?;
                    log.append_batch(1, 1, fsync, &records(&["before"]))?;
                    log.fault = Some(fault);
                    assert!(log.append_batch(1, 2, fsync, &records(batch)).is_err());
                    assert_eq!(payloads(&log)?, ["before"]);

                    log.fault = None;
                    log.append_batch(1, 4, fsync, &records(&["after"]))?;
                    assert_eq!(payloads(&log)?, ["before", "after"]);
                    drop(log);
                    let reopened = PartitionLog::open(path, SegmentOptions::default())?;
                    assert_eq!(payloads(&reopened)?, ["before", "after"]);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn old_sync_completion_cannot_clean_a_rotated_segment() -> LogResult<()> {
        let dir = tempfile::tempdir()?;
        let mut log = PartitionLog::open(
            dir.path().join("p"),
            SegmentOptions {
                max_segment_bytes: 1,
                ..SegmentOptions::default()
            },
        )?;
        log.append_batch(1, 1, FsyncPolicy::Os, &records(&["a"]))?;
        let old = log.begin_sync()?.ok_or(LogError::Fenced)?;
        log.append_batch(1, 2, FsyncPolicy::Os, &records(&["b"]))?;
        assert_eq!(log.segments.len(), 2);
        log.finish_sync(&old, old.run())?;
        let new = log.begin_sync()?.ok_or(LogError::Fenced)?;
        log.finish_sync(&new, new.run())?;
        assert!(log.begin_sync()?.is_none());
        Ok(())
    }

    #[test]
    fn appends_continue_during_a_background_sync() -> LogResult<()> {
        let dir = tempfile::tempdir()?;
        let mut log = PartitionLog::open(dir.path().join("p"), SegmentOptions::default())?;
        assert!(log.begin_sync()?.is_none());
        let first = log.append_batch(1, 1, FsyncPolicy::Os, &records(&["a"]))?;
        assert_eq!(first, 1);
        let Some(sync) = log.begin_sync()? else {
            return Err(LogError::InvalidArgument("nothing to sync".into()));
        };
        log.append_batch(1, 2, FsyncPolicy::Os, &records(&["b"]))?;
        log.finish_sync(&sync, sync.run())?;
        // The sync may have missed "b", so the partition still needs one.
        let Some(sync) = log.begin_sync()? else {
            return Err(LogError::InvalidArgument("lost an unsynced append".into()));
        };
        log.finish_sync(&sync, sync.run())?;
        assert!(log.begin_sync()?.is_none());

        log.append_batch(1, 3, FsyncPolicy::Os, &records(&["c"]))?;
        log.fault = Some(Fault::Sync);
        let Some(sync) = log.begin_sync()? else {
            return Err(LogError::InvalidArgument("nothing to sync".into()));
        };
        log.fault = None;
        assert!(log.finish_sync(&sync, sync.run()).is_err());
        assert!(
            log.append_batch(1, 4, FsyncPolicy::Os, &records(&["no"]))
                .is_err()
        );
        assert!(log.begin_sync().is_err());
        Ok(())
    }

    #[test]
    fn a_segment_outgrows_its_limit_only_while_the_disk_is_behind() -> LogResult<()> {
        let dir = tempfile::tempdir()?;
        let options = SegmentOptions {
            max_segment_bytes: 1024 * 1024,
            ..SegmentOptions::default()
        };
        let mut log = PartitionLog::open(dir.path().join("p"), options)?;
        let mebibyte = "x".repeat(1024 * 1024);
        let mut next = 1;
        let mut append = |log: &mut PartitionLog, policy| {
            let done = log.append_batch(1, next, policy, &records(&[&mebibyte]));
            next += 1;
            done.map(|_| log.segments.len())
        };
        // A small rest is synced on the spot.
        for segments in 1..4 {
            assert_eq!(append(&mut log, FsyncPolicy::Os)?, segments);
        }

        log.options.max_segment_bytes = 8 * 1024 * 1024;
        while log.segments.last().is_none_or(|s| s.record_count < 8) {
            append(&mut log, FsyncPolicy::Os)?;
        }
        let behind = log.segments.len();
        for _ in 0..10 {
            assert_eq!(append(&mut log, FsyncPolicy::Os)?, behind);
        }
        // The background sync caught up, so the next append starts a segment.
        let Some(sync) = log.begin_sync()? else {
            return Err(LogError::InvalidArgument("nothing to sync".into()));
        };
        log.finish_sync(&sync, sync.run())?;
        assert_eq!(append(&mut log, FsyncPolicy::Os)?, behind + 1);

        // Without any sync the limit is final.
        for _ in 0..=8 * MAX_SEGMENT_STRETCH {
            append(&mut log, FsyncPolicy::Os)?;
        }
        assert_eq!(log.segments.len(), behind + 2);
        let stored = log.read(1, 1_000, usize::MAX)?;
        assert!((1..).zip(&stored).all(|(n, record)| record.sequence == n));
        Ok(())
    }

    #[test]
    fn publishers_slow_down_only_while_the_disk_is_far_behind() -> LogResult<()> {
        let dir = tempfile::tempdir()?;
        let options = SegmentOptions {
            max_segment_bytes: 8 * 1024 * 1024,
            ..SegmentOptions::default()
        };
        let mut log = PartitionLog::open(dir.path().join("p"), options)?;
        let mebibyte = "x".repeat(1024 * 1024);
        let mut next = 1;
        let mut append = |log: &mut PartitionLog| {
            next += 1;
            log.append_batch(1, next - 1, FsyncPolicy::Os, &records(&[&mebibyte]))
        };
        for _ in 0..8 * PACED_SEGMENT_STRETCH - 1 {
            append(&mut log)?;
            assert_eq!(log.pace(1024 * 1024), None);
        }
        append(&mut log)?;
        log.disk_speed = 100 * 1024 * 1024;
        // 60 % of the disk's speed. Short waits add up to one that a timer can keep.
        let wait = log.pace(6 * 1024 * 1024);
        assert!(wait.is_some_and(|w| w.abs_diff(Duration::from_millis(100)).as_millis() < 2));
        let waits: Vec<_> = (0..10).filter_map(|_| log.pace(64 * 1024)).collect();
        assert_eq!(waits.len(), 2);

        // Once the disk caught up, the next segment starts and nobody waits.
        let Some(sync) = log.begin_sync()? else {
            return Err(LogError::InvalidArgument("nothing to sync".into()));
        };
        log.finish_sync(&sync, sync.run())?;
        assert_eq!(log.pace(1024 * 1024), None);
        append(&mut log)?;
        assert_eq!(log.segments.len(), 2);
        assert_eq!(log.pace(1024 * 1024), None);
        Ok(())
    }

    #[test]
    fn a_failed_sync_stops_writes_until_reopen() -> LogResult<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("p");
        let mut log = PartitionLog::open(path.clone(), SegmentOptions::default())?;
        log.append_batch(1, 1, FsyncPolicy::Always, &records(&["before"]))?;
        log.fault = Some(Fault::Sync);
        assert!(
            log.append_batch(1, 2, FsyncPolicy::Always, &records(&["lost"]))
                .is_err()
        );
        log.fault = None;
        for fsync in [FsyncPolicy::Always, FsyncPolicy::Os] {
            assert!(log.append_batch(1, 3, fsync, &records(&["no"])).is_err());
        }
        assert!(log.compact_by_key().is_err());
        assert_eq!(payloads(&log)?, ["before"]);
        drop(log);

        let mut log = PartitionLog::open(path, SegmentOptions::default())?;
        log.append_batch(1, 2, FsyncPolicy::Always, &records(&["after"]))?;
        assert_eq!(payloads(&log)?, ["before", "after"]);

        // A background sync that fails must also be remembered.
        log.append_batch(1, 3, FsyncPolicy::Os, &records(&["unsynced"]))?;
        log.fault = Some(Fault::Sync);
        assert!(log.sync_if_dirty().is_err());
        assert!(log.enforce_retention(i64::MAX, 1, 1).is_err());
        assert!(log.compact_by_key().is_err());
        log.fault = None;
        assert!(log.sync_if_dirty().is_err());
        assert!(
            log.append_batch(1, 4, FsyncPolicy::Os, &records(&["no"]))
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn index_failure_does_not_fail_a_stored_append() -> LogResult<()> {
        let dir = tempfile::tempdir()?;
        let options = SegmentOptions {
            index_interval_bytes: 1,
            ..SegmentOptions::default()
        };
        let mut log = PartitionLog::open(dir.path().join("p"), options)?;
        log.append_batch(1, 1, FsyncPolicy::Always, &records(&["a"]))?;
        for path in [&log.segments[0].idx_path, &log.segments[0].tix_path] {
            fs::remove_file(path)?;
            fs::create_dir(path)?;
        }
        log.append_batch(1, 2, FsyncPolicy::Always, &records(&["b", "c"]))?;
        assert_eq!(payloads(&log)?, ["a", "b", "c"]);
        Ok(())
    }

    #[test]
    fn a_segment_interrupted_at_creation_does_not_block_startup() -> LogResult<()> {
        for len in [0, 10] {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("p");
            let mut log = PartitionLog::open(path.clone(), SegmentOptions::default())?;
            log.append_batch(1, 1, FsyncPolicy::Always, &records(&["a"]))?;
            drop(log);
            let (seg, _, _) = segment_paths(&path, 7);
            fs::write(seg, &SEGMENT_MAGIC.repeat(2)[..len])?;
            for expected in [7, 8] {
                let mut log = PartitionLog::open(path.clone(), SegmentOptions::default())?;
                assert_eq!(log.next_sequence(), expected);
                log.append_batch(1, expected, FsyncPolicy::Always, &records(&["b"]))?;
            }
        }
        Ok(())
    }

    type Damage = fn(&mut Vec<u8>, usize);

    #[test]
    fn only_a_tail_without_intact_records_is_truncated() -> LogResult<()> {
        let frame = 64 + 1;
        let header = SEGMENT_HEADER_LEN;
        let second = header + frame;
        // (name, change to the file, whether it opens and with which records)
        let cases: [(&str, Damage, Option<&[&str]>); 5] = [
            ("cut", |d, _| d.truncate(d.len() - 3), Some(&["a", "b"])),
            (
                "zeros after power loss",
                |d, _| {
                    let len = d.len();
                    d[len - 65..].fill(0);
                    d.extend([0; 200]);
                },
                Some(&["a", "b"]),
            ),
            (
                "bad CRC at the end",
                |d, _| *d.last_mut().unwrap_or(&mut 0) ^= 1,
                Some(&["a", "b"]),
            ),
            ("bad CRC in the middle", |d, at| d[at + 64] ^= 1, None),
            (
                "partial append followed by events",
                |d, at| {
                    let garbage = d[at..at + 40].to_vec();
                    d.splice(at..at, garbage);
                },
                None,
            ),
        ];
        for (name, damage, expected) in cases {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("p");
            let mut log = PartitionLog::open(path.clone(), SegmentOptions::default())?;
            log.append_batch(1, 1, FsyncPolicy::Always, &records(&["a", "b", "c"]))?;
            drop(log);
            let (seg, _, _) = segment_paths(&path, 1);
            let mut data = fs::read(&seg)?;
            damage(&mut data, second);
            fs::write(&seg, &data)?;
            let opened = PartitionLog::open(path.clone(), SegmentOptions::default());
            if let Some(expected) = expected {
                assert_eq!(payloads(&opened?)?, expected, "{name}");
                let copy = fs::read(seg.with_extension(format!("damaged-{}", second + frame)));
                let tail = &data[second + frame..];
                assert_eq!(copy.is_ok(), tail.iter().any(|&b| b != 0), "{name}");
                assert!(
                    copy.is_ok_and(|c| c == tail) || name.starts_with("zeros"),
                    "{name}"
                );
                continue;
            }
            assert!(matches!(opened, Err(LogError::Corruption(_))), "{name}");
            assert_eq!(fs::read(&seg)?, data, "{name}");
            let options = SegmentOptions {
                drop_damaged_records: true,
                ..SegmentOptions::default()
            };
            assert_eq!(payloads(&PartitionLog::open(path, options)?)?, ["a"]);
            let copy = seg.with_extension(format!("damaged-{second}"));
            assert_eq!(fs::read(copy)?, data[second..], "{name}");
        }
        Ok(())
    }

    #[test]
    fn a_short_closed_segment_is_not_replaced_by_an_empty_one() -> LogResult<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("p");
        let options = SegmentOptions {
            max_segment_bytes: 1,
            ..SegmentOptions::default()
        };
        let mut log = PartitionLog::open(path.clone(), options)?;
        log.append_batch(1, 1, FsyncPolicy::Always, &records(&["a"]))?;
        log.append_batch(1, 2, FsyncPolicy::Always, &records(&["b"]))?;
        drop(log);
        let (seg, _, _) = segment_paths(&path, 1);
        fs::write(&seg, [7; 10])?;
        assert!(PartitionLog::open(path, options).is_err());
        assert_eq!(fs::read(&seg)?, [7; 10]);
        Ok(())
    }

    #[test]
    fn searching_a_hostile_tail_stays_bounded() -> LogResult<()> {
        // Every 64 bytes, a plausible header of a record that spans half the data.
        let mut tail = vec![0_u8; 32 << 20];
        let body = tail.len() / 2;
        for at in (0..body - 64).step_by(64) {
            let payload = u32::try_from(body - RECORD_META_LEN).unwrap_or(0);
            tail[at..at + 4].copy_from_slice(&u32::try_from(body).unwrap_or(0).to_le_bytes());
            tail[at + 4] = 1;
            tail[at + 20..at + 28].fill(0xff);
            tail[at + 60..at + 64].copy_from_slice(&payload.to_le_bytes());
        }
        let started = std::time::Instant::now();
        assert!(has_intact_record(&tail, 1)?);
        assert!(started.elapsed() < std::time::Duration::from_secs(30));
        Ok(())
    }
}
