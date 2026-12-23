//! Reserves zeroed space at the end of the active segment.
//!
//! A sync of a file that grew also has to commit its new size and blocks, which costs more than
//! the data itself. Synced appends therefore overwrite zeros written earlier. The zeros are cut
//! off when the segment closes, when the log closes, and at the next start after a crash.
use std::io::{Seek, SeekFrom, Write};

use tracing::{debug, error};

use super::PartitionLog;
use crate::{LogError, LogResult};

/// Zeros that always follow the last record of a segment with reserved space. Recovery needs them
/// to tell such a segment from one that grew with each append.
pub(super) const MARGIN: u64 = 4096;
/// Synced appends in a row before space is reserved. Occasional ones do not repay the zeros.
const STREAK: u8 = 8;

impl PartitionLog {
    /// Prepares the file for an append of `bytes` that is `synced` or not.
    pub(super) fn reserve(&mut self, bytes: u64, synced: bool) -> LogResult<()> {
        if !synced {
            // Several unsynced appends in reserved space could reach the disk out of order.
            self.synced_streak = 0;
            return self.release();
        }
        self.synced_streak = self.synced_streak.saturating_add(1);
        let size = self.segments.last().map_or(0, |s| s.size_bytes);
        let needed = size.saturating_add(bytes).saturating_add(MARGIN);
        if self.options.reserve_bytes == 0
            || self.synced_streak < STREAK
            || self.reserved_until >= needed
        {
            return Ok(());
        }
        let Some(file) = self.active_file.as_mut() else {
            return Ok(());
        };
        let from = self.reserved_until.max(size);
        let until = needed.saturating_add(self.options.reserve_bytes);
        let zeros = vec![0; usize::try_from(until - from).unwrap_or(0)];
        let written = file
            .seek(SeekFrom::Start(from))
            .and_then(|_| file.write_all(&zeros));
        // Set in both cases, so that a failed attempt is cut off too.
        self.reserved_until = until;
        if let Err(err) = written {
            debug!(%err, "no space to reserve; appending without");
            self.synced_streak = 0;
            return self.release();
        }
        file.seek(SeekFrom::Start(size))?;
        Ok(())
    }

    /// Cuts the reserved space off.
    pub(super) fn release(&mut self) -> LogResult<()> {
        if self.reserved_until != 0 {
            self.rollback()?;
        }
        Ok(())
    }

    /// Cuts the reserved space off durably. Only the last segment may end in zeros.
    pub(super) fn close_segment(&mut self) -> LogResult<()> {
        if self.reserved_until != 0 {
            self.release()?;
            if let Some(file) = &self.active_file
                && let Err(err) = file.sync_all()
            {
                error!(%err, "sync failed; partition is now read-only");
                self.fenced = true;
                return Err(LogError::Fenced);
            }
        }
        Ok(())
    }
}

impl Drop for PartitionLog {
    fn drop(&mut self) {
        // If the length differs, the files were opened again and this log no longer owns them.
        let owned = self
            .active_file
            .as_ref()
            .and_then(|file| file.metadata().ok())
            .is_some_and(|file| file.len() == self.reserved_until);
        if owned && let Err(err) = self.release() {
            debug!(%err, "reserved space stays until the next start");
        }
    }
}

/// Whether the segment had reserved space when the process or the machine stopped.
pub(super) fn was_reserved(tail: &[u8]) -> bool {
    let margin = usize::try_from(MARGIN).unwrap_or(usize::MAX);
    tail.len() >= margin && tail[tail.len() - margin..].iter().all(|&b| b == 0)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::super::{FsyncPolicy, LogRecord, SegmentOptions};
    use super::*;
    use std::fs;
    use std::path::{Path, PathBuf};

    const FRAME: usize = 64 + 100;

    fn batch(log: &mut PartitionLog, sync: FsyncPolicy, count: usize) {
        let first = log.next_sequence();
        let record = |n: usize| LogRecord {
            key: bytes::Bytes::new(),
            headers: bytes::Bytes::new(),
            payload: vec![u8::try_from(first).unwrap() + u8::try_from(n).unwrap(); 100].into(),
            timestamp_ns: 1,
            ttl_ms: 0,
            deliver_at_ns: 0,
        };
        let records: Vec<_> = (0..count).map(record).collect();
        log.append_batch(0, first, sync, &records).unwrap();
    }

    fn open(dir: &Path) -> LogResult<PartitionLog> {
        PartitionLog::open(dir.to_owned(), SegmentOptions::default())
    }

    fn sequences(log: &PartitionLog) -> Vec<u64> {
        let records = log.read(0, usize::MAX, usize::MAX).unwrap();
        records.iter().map(|r| r.sequence).collect()
    }

    /// The segment files as a stopped machine leaves them.
    fn crash(from: &Path, to: &Path) -> PathBuf {
        fs::create_dir_all(to).unwrap();
        let segment = "00000000000000000001.seg";
        fs::copy(from.join(segment), to.join(segment)).unwrap();
        to.join(segment)
    }

    #[test]
    fn reserved_space_never_outlives_its_segment() {
        let root = tempfile::tempdir().unwrap();
        let (live, crashed) = (root.path().join("live"), root.path().join("crashed"));
        let mut log = open(&live).unwrap();
        for _ in 0..20 {
            batch(&mut log, FsyncPolicy::Always, 1);
        }
        let data = (32 + 20 * FRAME) as u64;
        assert_eq!(log.stats().byte_size, data);
        let file = crash(&live, &crashed);
        assert!(fs::metadata(&file).unwrap().len() > data + MARGIN);
        assert_eq!(sequences(&open(&crashed).unwrap()).len(), 20);
        assert_eq!(fs::metadata(&file).unwrap().len(), data);

        // An unsynced append must not use it, and closing the log removes it.
        let live_file = live.join("00000000000000000001.seg");
        batch(&mut log, FsyncPolicy::Os, 1);
        let len = |path: &Path| fs::metadata(path).unwrap().len();
        assert_eq!(len(&live_file), data + FRAME as u64);
        for _ in 0..10 {
            batch(&mut log, FsyncPolicy::Always, 1);
        }
        assert!(len(&live_file) > data + 11 * FRAME as u64);
        log.roll_segment(log.next_sequence(), 0).unwrap();
        assert_eq!(len(&live_file), data + 11 * FRAME as u64);
        batch(&mut log, FsyncPolicy::Always, 1);
        drop(log);
        assert_eq!(sequences(&open(&live).unwrap()).len(), 32);
    }

    #[test]
    fn a_stale_handle_does_not_cut_newer_events() {
        let root = tempfile::tempdir().unwrap();
        let mut stale = open(root.path()).unwrap();
        for _ in 0..9 {
            batch(&mut stale, FsyncPolicy::Always, 1);
        }
        let mut log = open(root.path()).unwrap();
        for _ in 0..9 {
            batch(&mut log, FsyncPolicy::Always, 1);
        }
        drop(stale);
        drop(log);
        assert_eq!(sequences(&open(root.path()).unwrap()).len(), 18);
    }

    /// Sectors of the last batch reach the disk in any order. It was never acknowledged, so the
    /// log opens without it. Damage to an earlier batch is still reported.
    #[test]
    fn only_the_last_batch_may_be_incomplete() {
        let root = tempfile::tempdir().unwrap();
        let live = root.path().join("live");
        let mut log = open(&live).unwrap();
        for _ in 0..10 {
            batch(&mut log, FsyncPolicy::Always, 1);
        }
        batch(&mut log, FsyncPolicy::Always, 4);
        let start = |record: usize| 32 + record * FRAME;
        for lost in 0..4 {
            let dir = root.path().join(format!("lost-{lost}"));
            let file = crash(&live, &dir);
            let mut data = fs::read(&file).unwrap();
            data[start(10 + lost)..start(11 + lost)].fill(0);
            fs::write(&file, data).unwrap();
            let mut log = open(&dir).unwrap();
            assert_eq!(sequences(&log).len(), 10 + lost);
            batch(&mut log, FsyncPolicy::Always, 1);
            drop(log);
            assert_eq!(sequences(&open(&dir).unwrap()).len(), 11 + lost);
        }
        let dir = root.path().join("damaged");
        let file = crash(&live, &dir);
        let mut data = fs::read(&file).unwrap();
        data[start(5) + 80] ^= 1;
        fs::write(&file, &data).unwrap();
        assert!(open(&dir).is_err());
        assert_eq!(fs::read(&file).unwrap(), data);
    }
}
