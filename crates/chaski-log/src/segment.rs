//! Append-only segment files (`.seg`), sparse offset indexes (`.idx`),
//! timestamp indexes (`.tix`), crash recovery, retention, and key compaction.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use crc32fast::Hasher;
use tracing::{debug, warn};

use crate::error::{LogError, LogResult};
use crate::types::{CompactionStats, FsyncPolicy, LogRecord, PartitionStats, StoredRecord};

/// 8-byte segment file magic header (`"CHASKILG"`).
const SEGMENT_MAGIC: [u8; 8] = *b"CHASKILG";
/// Current on-disk segment format version.
const SEGMENT_VERSION: u16 = 1;
/// Fixed segment file header size in bytes.
const SEGMENT_HEADER_LEN: usize = 32;
/// Fixed record envelope prefix size (excluding `record_len` + `crc32` = 8 bytes):
/// `flags(2) + reserved(2) + term(8) + seq(8) + ts(8) + ttl(8) + deliver_at(8) + key_len(4) + hdr_len(4) + pay_len(4) = 56`.
const RECORD_META_LEN: usize = 56;
/// Maximum allowed single record frame size (64 MiB).
const MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;
/// Default segment roll threshold (64 MiB).
pub const DEFAULT_MAX_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
/// Default sparse index interval in bytes.
pub const DEFAULT_INDEX_INTERVAL_BYTES: u64 = 4096;

/// Tuning parameters for [`PartitionLog`].
#[derive(Debug, Clone, Copy)]
pub struct SegmentOptions {
    /// Maximum bytes in a segment before rolling to a new `.seg` file.
    pub max_segment_bytes: u64,
    /// Bytes written between sparse `.idx`/`.tix` index checkpoints.
    pub index_interval_bytes: u64,
}

impl Default for SegmentOptions {
    fn default() -> Self {
        Self {
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
            index_interval_bytes: DEFAULT_INDEX_INTERVAL_BYTES,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct OffsetIndexEntry {
    sequence: u64,
    offset: u64,
}

#[derive(Debug, Clone, Copy)]
struct TimeIndexEntry {
    timestamp_ns: i64,
    sequence: u64,
}

#[derive(Debug)]
struct Segment {
    last_sequence: u64,
    min_timestamp_ns: i64,
    max_timestamp_ns: i64,
    record_count: u64,
    size_bytes: u64,
    allocated_bytes: u64,
    bytes_since_index: u64,
    seg_path: PathBuf,
    idx_path: PathBuf,
    tix_path: PathBuf,
    offset_index: Vec<OffsetIndexEntry>,
    time_index: Vec<TimeIndexEntry>,
}

/// Manages all segments (closed + active) for a single `(namespace, stream, partition)`.
#[derive(Debug)]
pub struct PartitionLog {
    dir: PathBuf,
    options: SegmentOptions,
    segments: Vec<Segment>,
    active_file: Option<File>,
    active_idx_file: Option<File>,
    active_tix_file: Option<File>,
    next_sequence: u64,
    dirty_since_sync: bool,
    wal_dirty: bool,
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

        for base_seq in base_sequences {
            let seg = recover_segment(&dir, base_seq, options.index_interval_bytes)?;
            if seg.last_sequence > max_seq {
                max_seq = seg.last_sequence;
            }
            segments.push(seg);
        }

        let (active_file, active_idx_file, active_tix_file) = if let Some(last) = segments.last() {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&last.seg_path)?;
            f.seek(SeekFrom::Start(last.size_bytes))?;
            let idx_f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&last.idx_path)?;
            let tix_f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&last.tix_path)?;
            (Some(f), Some(idx_f), Some(tix_f))
        } else {
            (None, None, None)
        };

        Ok(Self {
            dir,
            options,
            segments,
            active_file,
            active_idx_file,
            active_tix_file,
            next_sequence: max_seq.saturating_add(1),
            dirty_since_sync: false,
            wal_dirty: false,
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
    /// # Errors
    /// Returns [`LogError`] on I/O failure or oversized records.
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

        let append_timer = crate::timing::APPEND.start();
        let mut encoded_frames = Vec::with_capacity(records.len());
        let mut batch_bytes = 0u64;
        for (idx, rec) in records.iter().enumerate() {
            let seq = first_sequence.saturating_add(idx as u64);
            let frame = encode_record(raft_term, seq, rec)?;
            batch_bytes = batch_bytes.saturating_add(frame.len() as u64);
            encoded_frames.push((seq, rec.timestamp_ns, frame));
        }

        let need_roll = self.segments.last().is_none_or(|seg| {
            seg.size_bytes > SEGMENT_HEADER_LEN as u64
                && seg.size_bytes.saturating_add(batch_bytes) > self.options.max_segment_bytes
        });

        if need_roll {
            self.roll_segment(first_sequence, records[0].timestamp_ns)?;
        }

        let file = self
            .active_file
            .as_mut()
            .ok_or_else(|| LogError::Corruption("missing active segment handle".to_owned()))?;
        let seg = self
            .segments
            .last_mut()
            .ok_or_else(|| LogError::Corruption("missing active segment metadata".to_owned()))?;

        let required_end = seg.size_bytes.saturating_add(batch_bytes);
        if required_end > seg.allocated_bytes {
            seg.allocated_bytes = required_end;
        }

        let mut new_offset_entries = Vec::new();
        let mut new_time_entries = Vec::new();

        write_frames(file, &encoded_frames)?;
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

            if seg.offset_index.is_empty()
                || seg.bytes_since_index >= self.options.index_interval_bytes
            {
                let off_entry = OffsetIndexEntry {
                    sequence: *seq,
                    offset: record_offset,
                };
                let time_entry = TimeIndexEntry {
                    timestamp_ns: seg.max_timestamp_ns,
                    sequence: *seq,
                };
                seg.offset_index.push(off_entry);
                seg.time_index.push(time_entry);
                new_offset_entries.push(off_entry);
                new_time_entries.push(time_entry);
                seg.bytes_since_index = 0;
            } else {
                seg.bytes_since_index = seg.bytes_since_index.saturating_add(frame_len);
            }
        }

        if !new_offset_entries.is_empty() {
            flush_index_entries(
                self.active_idx_file.as_mut(),
                self.active_tix_file.as_mut(),
                &seg.idx_path,
                &seg.tix_path,
                &new_offset_entries,
                &new_time_entries,
            )?;
        }

        drop(append_timer);
        match fsync {
            FsyncPolicy::Always => {
                sync_data_blocking(file)?;
                self.dirty_since_sync = false;
            }
            FsyncPolicy::Interval { .. } | FsyncPolicy::Os => {
                self.dirty_since_sync = true;
            }
        }

        let last_seq = first_sequence.saturating_add((records.len() - 1) as u64);
        if last_seq >= self.next_sequence {
            self.next_sequence = last_seq.saturating_add(1);
        }

        Ok(last_seq)
    }

    /// Appends a batch of records that is durably protected by the cross-stream
    /// Group Commit WAL. Writes to the active segment in page cache without marking
    /// `dirty_since_sync` (avoiding redundant 10ms interval flushes), while marking
    /// `wal_dirty` so WAL checkpoints and graceful shutdown sync the segment.
    ///
    /// # Errors
    /// Returns [`LogError`] on I/O failure or oversized records.
    pub fn append_batch_wal_backed(
        &mut self,
        raft_term: u64,
        first_sequence: u64,
        records: &[LogRecord],
    ) -> LogResult<u64> {
        let prev_dirty = self.dirty_since_sync;
        let last_seq = self.append_batch(raft_term, first_sequence, FsyncPolicy::Os, records)?;
        self.dirty_since_sync = prev_dirty;
        self.wal_dirty = true;
        Ok(last_seq)
    }

    /// Flushes any dirty writes to disk via `sync_data()`.
    ///
    /// # Errors
    /// Returns [`LogError::Io`] if `sync_data` fails.
    pub fn sync_if_dirty(&mut self) -> LogResult<()> {
        if self.dirty_since_sync
            && let Some(file) = self.active_file.as_ref()
        {
            {
                let _sync = crate::timing::FSYNC.start();
                file.sync_data()?;
            }
            self.dirty_since_sync = false;
            self.wal_dirty = false;
        }
        Ok(())
    }

    /// Flushes any segment with either interval-dirty or WAL-backed writes (used
    /// during WAL checkpointing and graceful shutdown).
    ///
    /// # Errors
    /// Returns [`LogError::Io`] if `sync_data` fails.
    pub fn sync_for_checkpoint(&mut self) -> LogResult<()> {
        if (self.dirty_since_sync || self.wal_dirty)
            && let Some(file) = self.active_file.as_ref()
        {
            {
                let _sync = crate::timing::FSYNC.start();
                file.sync_data()?;
            }
            self.dirty_since_sync = false;
            self.wal_dirty = false;
        }
        Ok(())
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
        if max_records == 0 || self.segments.is_empty() {
            return Ok(Vec::new());
        }

        let mut results = Vec::new();
        let mut accumulated_bytes = 0usize;

        for seg in &self.segments {
            if seg.record_count == 0 || seg.last_sequence < from_sequence {
                continue;
            }

            let start_offset = lookup_offset(&seg.offset_index, from_sequence);
            let mut file = File::open(&seg.seg_path)?;
            file.seek(SeekFrom::Start(start_offset))?;

            let mut offset = start_offset;
            while offset < seg.size_bytes && results.len() < max_records {
                let Some((rec, consumed)) = read_next_record(&mut file)? else {
                    break;
                };
                offset = offset.saturating_add(consumed);

                if rec.sequence < from_sequence {
                    continue;
                }

                let rec_size = rec.key.len() + rec.headers.len() + rec.payload.len();
                if !results.is_empty() && accumulated_bytes.saturating_add(rec_size) > max_bytes {
                    return Ok(results);
                }

                accumulated_bytes = accumulated_bytes.saturating_add(rec_size);
                results.push(rec);
            }

            if results.len() >= max_records {
                break;
            }
        }

        Ok(results)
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

            let candidate_seq = lookup_sequence_by_time(&seg.time_index, from_timestamp_ns);
            let start_offset = lookup_offset(&seg.offset_index, candidate_seq);
            let mut file = File::open(&seg.seg_path)?;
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
        if let (Some(file), Some(prev_seg)) = (self.active_file.as_ref(), self.segments.last_mut())
        {
            if prev_seg.allocated_bytes > prev_seg.size_bytes {
                file.set_len(prev_seg.size_bytes)?;
                prev_seg.allocated_bytes = prev_seg.size_bytes;
                self.dirty_since_sync = true;
            }
            if self.dirty_since_sync {
                {
                    let _sync = crate::timing::FSYNC.start();
                    file.sync_data()?;
                }
                self.dirty_since_sync = false;
            }
        }

        let (seg_path, idx_path, tix_path) = segment_paths(&self.dir, base_sequence);
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&seg_path)?;

        let header = encode_segment_header(base_sequence, created_at_ns);
        file.write_all(&header)?;
        let header_len = SEGMENT_HEADER_LEN as u64;
        let allocated_bytes = header_len;

        // Create empty index files and keep append handles open.
        let idx_file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&idx_path)?;
        let tix_file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tix_path)?;

        let seg = Segment {
            last_sequence: base_sequence.saturating_sub(1),
            min_timestamp_ns: created_at_ns,
            max_timestamp_ns: created_at_ns,
            record_count: 0,
            size_bytes: header_len,
            allocated_bytes,
            bytes_since_index: 0,
            seg_path,
            idx_path,
            tix_path,
            offset_index: Vec::new(),
            time_index: Vec::new(),
        };

        self.segments.push(seg);
        self.active_file = Some(file);
        self.active_idx_file = Some(idx_file);
        self.active_tix_file = Some(tix_file);
        Ok(())
    }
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

fn encode_record(raft_term: u64, sequence: u64, rec: &LogRecord) -> LogResult<Vec<u8>> {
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
    frame.extend_from_slice(&0u16.to_le_bytes()); // reserved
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
fn read_next_record(file: &mut File) -> LogResult<Option<(StoredRecord, u64)>> {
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

    if prefix == [0u8; 8] {
        return Ok(None);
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

fn recover_segment(
    dir: &Path,
    base_sequence: u64,
    index_interval_bytes: u64,
) -> LogResult<Segment> {
    let (seg_path, idx_path, tix_path) = segment_paths(dir, base_sequence);
    let mut file = OpenOptions::new().read(true).write(true).open(&seg_path)?;

    let mut header_buf = [0u8; SEGMENT_HEADER_LEN];
    file.read_exact(&mut header_buf)?;
    let (header_base_seq, created_at_ns) = decode_segment_header(&header_buf)?;
    if header_base_seq != base_sequence {
        return Err(LogError::Corruption(format!(
            "segment filename base_seq {base_sequence} != header {header_base_seq}"
        )));
    }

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

    let mut allocated_bytes = file_len;
    while offset < file_len {
        match read_next_record(&mut file) {
            Ok(Some((rec, consumed))) => {
                if offset_index.is_empty() || bytes_since_index >= index_interval_bytes {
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
                warn!(
                    path = %seg_path.display(),
                    truncate_to = last_valid_offset,
                    original_len = file_len,
                    reason = %reason,
                    "crash recovery: truncating torn trailing record"
                );
                file.set_len(last_valid_offset)?;
                allocated_bytes = last_valid_offset;
                {
                    let _sync = crate::timing::FSYNC.start();
                    file.sync_data()?;
                }
                break;
            }
            Err(other) => return Err(other),
        }
    }

    // Reconcile index files from recovered segment truth.
    rewrite_offset_index(&idx_path, &offset_index)?;
    rewrite_time_index(&tix_path, &time_index)?;

    debug!(
        path = %seg_path.display(),
        records = record_count,
        bytes = last_valid_offset,
        "recovered segment"
    );

    Ok(Segment {
        last_sequence,
        min_timestamp_ns,
        max_timestamp_ns,
        record_count,
        size_bytes: last_valid_offset,
        allocated_bytes,
        bytes_since_index,
        seg_path,
        idx_path,
        tix_path,
        offset_index,
        time_index,
    })
}

fn lookup_offset(index: &[OffsetIndexEntry], target_sequence: u64) -> u64 {
    if index.is_empty() {
        return SEGMENT_HEADER_LEN as u64;
    }
    let pos = index.partition_point(|e| e.sequence <= target_sequence);
    if pos == 0 {
        SEGMENT_HEADER_LEN as u64
    } else {
        index[pos - 1].offset
    }
}

fn lookup_sequence_by_time(index: &[TimeIndexEntry], target_ts_ns: i64) -> u64 {
    if index.is_empty() {
        return 0;
    }
    let pos = index.partition_point(|e| e.timestamp_ns < target_ts_ns);
    if pos == 0 {
        index[0].sequence
    } else {
        index[pos - 1].sequence
    }
}

fn sync_data_blocking(file: &File) -> LogResult<()> {
    let _sync = crate::timing::FSYNC.start();
    // Keep the partition lock and synchronous completion semantics,
    // but let Tokio move unrelated tasks off this worker during fdatasync.
    if tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    {
        tokio::task::block_in_place(|| file.sync_data())?;
    } else {
        file.sync_data()?;
    }
    Ok(())
}

fn flush_index_entries(
    idx_file: Option<&mut File>,
    tix_file: Option<&mut File>,
    idx_path: &Path,
    tix_path: &Path,
    offsets: &[OffsetIndexEntry],
    times: &[TimeIndexEntry],
) -> LogResult<()> {
    if let Some(file) = idx_file {
        write_offset_index(file, offsets)?;
    } else {
        append_offset_index(idx_path, offsets)?;
    }
    if let Some(file) = tix_file {
        write_time_index(file, times)?;
    } else {
        append_time_index(tix_path, times)?;
    }
    Ok(())
}

fn write_offset_index(file: &mut File, entries: &[OffsetIndexEntry]) -> LogResult<()> {
    let mut buf = Vec::with_capacity(entries.len() * 16);
    for e in entries {
        buf.extend_from_slice(&e.sequence.to_le_bytes());
        buf.extend_from_slice(&e.offset.to_le_bytes());
    }
    file.write_all(&buf)?;
    Ok(())
}

fn write_time_index(file: &mut File, entries: &[TimeIndexEntry]) -> LogResult<()> {
    let mut buf = Vec::with_capacity(entries.len() * 16);
    for e in entries {
        buf.extend_from_slice(&e.timestamp_ns.to_le_bytes());
        buf.extend_from_slice(&e.sequence.to_le_bytes());
    }
    file.write_all(&buf)?;
    Ok(())
}

fn append_offset_index(path: &Path, entries: &[OffsetIndexEntry]) -> LogResult<()> {
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    write_offset_index(&mut file, entries)
}

fn append_time_index(path: &Path, entries: &[TimeIndexEntry]) -> LogResult<()> {
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    write_time_index(&mut file, entries)
}

fn rewrite_offset_index(path: &Path, entries: &[OffsetIndexEntry]) -> LogResult<()> {
    let mut file = File::create(path)?;
    let mut buf = Vec::with_capacity(entries.len() * 16);
    for e in entries {
        buf.extend_from_slice(&e.sequence.to_le_bytes());
        buf.extend_from_slice(&e.offset.to_le_bytes());
    }
    file.write_all(&buf)?;
    Ok(())
}

fn rewrite_time_index(path: &Path, entries: &[TimeIndexEntry]) -> LogResult<()> {
    let mut file = File::create(path)?;
    let mut buf = Vec::with_capacity(entries.len() * 16);
    for e in entries {
        buf.extend_from_slice(&e.timestamp_ns.to_le_bytes());
        buf.extend_from_slice(&e.sequence.to_le_bytes());
    }
    file.write_all(&buf)?;
    Ok(())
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
