//! Sparse indexes of a segment: in memory while it takes appends, on disk once it is closed.
//!
//! The index files are written without a sync and may be damaged, so nothing they say is trusted.
//! A lookup that cannot be confirmed starts at the first record, which is slow and never wrong.
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use tracing::warn;

use super::{RECORD_META_LEN, SEGMENT_HEADER_LEN, Segment, read_i64_le, read_u64_le};
use crate::error::{LogError, LogResult};

/// Bytes of an entry in both index files.
const ENTRY_LEN: usize = 16;
/// Entries read at once at the end of a search, one page.
const CHUNK: u64 = 256;
/// Where the sequence is in a record frame.
const SEQUENCE_AT: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct OffsetIndexEntry {
    pub(super) sequence: u64,
    pub(super) offset: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TimeIndexEntry {
    /// Highest time of this record and all before it.
    pub(super) timestamp_ns: i64,
    pub(super) sequence: u64,
}

#[derive(Debug)]
pub(super) enum Index {
    Memory {
        offsets: Vec<OffsetIndexEntry>,
        times: Vec<TimeIndexEntry>,
    },
    /// The files hold this many entries each.
    Disk {
        entries: u64,
        times_crc: u32,
        warned: AtomicBool,
    },
}

impl Index {
    pub(super) const fn new() -> Self {
        Self::Memory {
            offsets: Vec::new(),
            times: Vec::new(),
        }
    }

    /// Adds an entry. Without it a read only starts earlier.
    pub(super) fn push(&mut self, offset: OffsetIndexEntry, time: TimeIndexEntry) {
        if let Self::Memory { offsets, times } = self {
            offsets.push(offset);
            times.push(time);
        }
    }
}

fn encode_offsets(entries: &[OffsetIndexEntry]) -> Vec<u8> {
    let pairs = entries
        .iter()
        .map(|e| [e.sequence.to_le_bytes(), e.offset.to_le_bytes()]);
    pairs.flatten().flatten().collect()
}

fn encode_times(entries: &[TimeIndexEntry]) -> Vec<u8> {
    let pairs = entries
        .iter()
        .map(|e| [e.timestamp_ns.to_le_bytes(), e.sequence.to_le_bytes()]);
    pairs.flatten().flatten().collect()
}

/// Opens both index files for appending, so that extending them costs no open and close.
pub(super) fn open_files(seg: &Segment) -> Option<(File, File)> {
    let open = |path: &Path| OpenOptions::new().create(true).append(true).open(path);
    match open(&seg.idx_path).and_then(|offsets| Ok((offsets, open(&seg.tix_path)?))) {
        Ok(files) => Some(files),
        Err(err) => {
            warn!(path = %seg.idx_path.display(), %err, "could not open segment index files");
            None
        }
    }
}

pub(super) fn append(
    (offsets, times): &mut (File, File),
    new_offsets: &[OffsetIndexEntry],
    new_times: &[TimeIndexEntry],
) -> std::io::Result<()> {
    offsets.write_all(&encode_offsets(new_offsets))?;
    times.write_all(&encode_times(new_times))
}

/// Replaces both index files.
pub(super) fn rewrite(
    idx_path: &Path,
    tix_path: &Path,
    offsets: &[OffsetIndexEntry],
    times: &[TimeIndexEntry],
) -> std::io::Result<()> {
    File::create(idx_path)?.write_all(&encode_offsets(offsets))?;
    File::create(tix_path)?.write_all(&encode_times(times))
}

fn lookup_offset(index: &[OffsetIndexEntry], target_sequence: u64) -> Option<OffsetIndexEntry> {
    let after = index.partition_point(|e| e.sequence <= target_sequence);
    after.checked_sub(1).map(|at| index[at])
}

fn lookup_sequence_by_time(index: &[TimeIndexEntry], target_ts_ns: i64) -> u64 {
    let after = index.partition_point(|e| e.timestamp_ns < target_ts_ns);
    index.get(after.saturating_sub(1)).map_or(0, |e| e.sequence)
}

fn read_offsets(file: &mut File, at: u64, count: u64) -> LogResult<Vec<OffsetIndexEntry>> {
    file.seek(SeekFrom::Start(at * ENTRY_LEN as u64))?;
    let mut raw = vec![0; usize::try_from(count).unwrap_or(0) * ENTRY_LEN];
    file.read_exact(&mut raw)?;
    raw.as_chunks::<ENTRY_LEN>()
        .0
        .iter()
        .map(|e| {
            Ok(OffsetIndexEntry {
                sequence: read_u64_le(&e[..8])?,
                offset: read_u64_le(&e[8..])?,
            })
        })
        .collect()
}

/// [`lookup_offset`] in a file, reading only the parts it needs.
fn search_offsets(
    path: &Path,
    entries: u64,
    target_sequence: u64,
) -> LogResult<Option<OffsetIndexEntry>> {
    let mut file = File::open(path)?;
    let (mut from, mut to) = (0, entries);
    while to - from > CHUNK {
        let middle = from + (to - from) / 2;
        if read_offsets(&mut file, middle, 1)?[0].sequence <= target_sequence {
            from = middle;
        } else {
            to = middle;
        }
    }
    let chunk = read_offsets(&mut file, from, to - from)?;
    Ok(lookup_offset(&chunk, target_sequence))
}

/// Checks that the record an entry names is where it says, and not after `target`.
fn confirm(file: &mut File, entry: OffsetIndexEntry, target: u64) -> LogResult<()> {
    let mut frame = [0; 8 + RECORD_META_LEN];
    file.seek(SeekFrom::Start(entry.offset))?;
    file.read_exact(&mut frame)?;
    let stored = read_u64_le(&frame[SEQUENCE_AT..SEQUENCE_AT + 8])?;
    if stored == entry.sequence && stored <= target {
        return Ok(());
    }
    Err(LogError::Corruption(
        "offset index does not match its segment".to_owned(),
    ))
}

impl Segment {
    /// Moves the index of a closed segment out of memory, if its files are complete or can be
    /// written again.
    pub(super) fn release_index(&mut self) {
        let Index::Memory { offsets, times } = &self.index else {
            return;
        };
        // An append that could not extend the files left them shorter.
        let expected = (offsets.len() * ENTRY_LEN) as u64;
        let complete = [&self.idx_path, &self.tix_path]
            .iter()
            .all(|path| std::fs::metadata(path).is_ok_and(|m| m.is_file() && m.len() == expected));
        if !complete && let Err(err) = rewrite(&self.idx_path, &self.tix_path, offsets, times) {
            warn!(path = %self.idx_path.display(), %err, "segment index stays in memory");
            return;
        }
        self.index = Index::Disk {
            entries: offsets.len() as u64,
            times_crc: crc32fast::hash(&encode_times(times)),
            warned: AtomicBool::new(false),
        };
    }

    /// Where to start reading `file`, this segment, for `sequence`. Everything before this place
    /// is earlier.
    pub(super) fn start_offset(&self, file: &mut File, sequence: u64) -> u64 {
        if self.first_sequence.is_none_or(|first| first >= sequence) {
            return SEGMENT_HEADER_LEN as u64;
        }
        let found = match &self.index {
            Index::Memory { offsets, .. } => lookup_offset(offsets, sequence),
            Index::Disk { entries, .. } => search_offsets(&self.idx_path, *entries, sequence)
                .and_then(|found| {
                    if let Some(entry) = found {
                        confirm(file, entry, sequence)?;
                    }
                    Ok(found)
                })
                .unwrap_or_else(|err| {
                    self.warn_unusable(&err);
                    None
                }),
        };
        found.map_or(SEGMENT_HEADER_LEN as u64, |entry| entry.offset)
    }

    /// Where to start reading for records from `timestamp_ns` on.
    pub(super) fn start_offset_by_time(&self, file: &mut File, timestamp_ns: i64) -> u64 {
        if self.min_timestamp_ns >= timestamp_ns {
            return SEGMENT_HEADER_LEN as u64;
        }
        let sequence = match &self.index {
            Index::Memory { times, .. } => lookup_sequence_by_time(times, timestamp_ns),
            Index::Disk {
                entries, times_crc, ..
            } => match self.read_times(*entries, *times_crc) {
                Ok(times) => lookup_sequence_by_time(&times, timestamp_ns),
                Err(err) => {
                    self.warn_unusable(&err);
                    0
                }
            },
        };
        self.start_offset(file, sequence)
    }

    /// The times cannot be checked against one record, so the whole file is.
    fn read_times(&self, entries: u64, crc: u32) -> LogResult<Vec<TimeIndexEntry>> {
        let raw = std::fs::read(&self.tix_path)?;
        if raw.len() as u64 != entries * ENTRY_LEN as u64 || crc32fast::hash(&raw) != crc {
            return Err(LogError::Corruption("time index has changed".to_owned()));
        }
        raw.as_chunks::<ENTRY_LEN>()
            .0
            .iter()
            .map(|e| {
                Ok(TimeIndexEntry {
                    timestamp_ns: read_i64_le(&e[..8])?,
                    sequence: read_u64_le(&e[8..])?,
                })
            })
            .collect()
    }

    /// Reads can repeat often, so this is logged once per segment.
    fn warn_unusable(&self, err: &LogError) {
        if let Index::Disk { warned, .. } = &self.index
            && !warned.swap(true, Ordering::Relaxed)
        {
            warn!(
                path = %self.idx_path.display(), %err,
                "segment index could not be used; such reads scan the segment"
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::super::{FsyncPolicy, LogRecord, PartitionLog, SegmentOptions};
    use super::*;

    const RECORDS: u64 = 3000;
    const OPTIONS: SegmentOptions = SegmentOptions {
        max_segment_bytes: 64 * 1024,
        // One entry for every two records, so that a search goes beyond one chunk.
        index_interval_bytes: 1,
        drop_damaged_records: false,
        reserve_bytes: 0,
    };

    /// Times go back now and then. Every sequence divisible by 7 is missing, as after compaction.
    fn time(sequence: u64) -> i64 {
        i64::try_from(1000 + sequence * 10 - (sequence % 5) * 30).unwrap()
    }

    fn sequences() -> impl Iterator<Item = u64> {
        (4..RECORDS).filter(|s| s % 7 != 0)
    }

    fn filled(dir: &Path) -> PartitionLog {
        let mut log = PartitionLog::open(dir.join("p"), OPTIONS).unwrap();
        for sequence in sequences() {
            let record = LogRecord {
                key: bytes::Bytes::new(),
                headers: bytes::Bytes::new(),
                payload: bytes::Bytes::new(),
                timestamp_ns: time(sequence),
                ttl_ms: 0,
                deliver_at_ns: 0,
            };
            log.append_batch(1, sequence, FsyncPolicy::Os, &[record])
                .unwrap();
        }
        log
    }

    fn on_disk(seg: &Segment) -> bool {
        matches!(seg.index, Index::Disk { .. })
    }

    /// Compares every lookup with a search that uses no index.
    fn check(log: &PartitionLog) {
        for from in (0..=RECORDS).step_by(11) {
            let found = log.read(from, 1, usize::MAX).unwrap();
            let expected = sequences().find(|s| *s >= from);
            assert_eq!(found.first().map(|r| r.sequence), expected, "from {from}");
        }
        for at in (0..=time(RECORDS)).step_by(997) {
            let found = log.read_by_timestamp(at, 3).unwrap();
            let found: Vec<_> = found.iter().map(|r| r.sequence).collect();
            let expected: Vec<_> = sequences().filter(|s| time(*s) >= at).take(3).collect();
            assert_eq!(found, expected, "at {at}");
        }
    }

    #[test]
    fn only_the_last_segment_keeps_its_index_in_memory() {
        let dir = tempfile::tempdir().unwrap();
        let log = filled(dir.path());
        for log in [
            log,
            PartitionLog::open(dir.path().join("p"), OPTIONS).unwrap(),
        ] {
            let (last, closed) = log.segments.split_last().unwrap();
            assert!(closed.len() > 1 && closed.iter().all(on_disk) && !on_disk(last));
            let Index::Disk { entries, .. } = closed[0].index else {
                unreachable!()
            };
            assert!(entries > CHUNK);
            check(&log);
        }
    }

    /// Whatever happens to the files of a running broker, no read misses an event.
    #[test]
    fn a_damaged_index_file_hides_no_event() {
        type Damage = fn(&Path);
        let damages: [Damage; 6] = [
            |path| std::fs::remove_file(path).unwrap(),
            |path| std::fs::write(path, []).unwrap(),
            |path| {
                let raw = std::fs::read(path).unwrap();
                std::fs::write(path, &raw[..raw.len() / 2 + 3]).unwrap();
            },
            |path| {
                let len = std::fs::read(path).unwrap().len();
                std::fs::write(path, vec![0; len]).unwrap();
            },
            // Right order and size, wrong places.
            |path| {
                let mut raw = std::fs::read(path).unwrap();
                raw.rotate_left(ENTRY_LEN * 3);
                std::fs::write(path, raw).unwrap();
            },
            // Every entry claims to be much earlier than it is.
            |path| {
                let mut raw = std::fs::read(path).unwrap();
                for entry in raw.as_chunks_mut::<ENTRY_LEN>().0 {
                    entry[1] = 0;
                }
                std::fs::write(path, raw).unwrap();
            },
        ];
        for (n, damage) in damages.iter().enumerate() {
            for files in [&["idx"][..], &["tix"], &["idx", "tix"]] {
                let dir = tempfile::tempdir().unwrap();
                let log = filled(dir.path());
                for extension in files {
                    damage(&log.segments[1].seg_path.with_extension(extension));
                }
                println!("damage {n} to {files:?}");
                check(&log);
                drop(log);
                check(&PartitionLog::open(dir.path().join("p"), OPTIONS).unwrap());
            }
        }
    }

    /// A segment whose index files missed an append writes them again when it closes, or keeps
    /// its index.
    #[test]
    fn files_that_missed_an_append_are_not_used_as_they_are() {
        for blocked in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut log = filled(dir.path());
            let at = log.segments.len() - 1;
            let last = log.segments.last_mut().unwrap();
            let path = last.idx_path.clone();
            let len = std::fs::metadata(&path).unwrap().len();
            let file = OpenOptions::new().write(true).open(&path).unwrap();
            file.set_len(len - 20).unwrap();
            if blocked {
                std::fs::remove_file(&path).unwrap();
                std::fs::create_dir(&path).unwrap();
            }
            log.roll_segment(RECORDS, 0).unwrap();
            assert_eq!(on_disk(&log.segments[at]), !blocked);
            check(&log);
        }
    }
}
