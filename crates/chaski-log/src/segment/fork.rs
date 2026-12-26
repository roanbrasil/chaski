//! Copies a partition for a fork without copying its closed segments.
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use super::{PartitionLog, read_next_record};
use crate::LogResult;

/// What remains to be copied once the partition is unlocked.
#[derive(Debug)]
pub struct ForkCopy {
    dir: PathBuf,
    /// Source, destination and length of the last segment, `None` for an empty fork.
    tail: Option<(File, PathBuf, u64)>,
    end: u64,
}

impl ForkCopy {
    /// Last sequence of the copy, `0` if it is empty.
    pub(crate) const fn end(&self) -> u64 {
        self.end
    }

    /// Copies the last segment and syncs the fork. Returns its last sequence.
    ///
    /// # Errors
    /// Returns I/O errors.
    pub fn finish(self) -> LogResult<u64> {
        if let Some((source, path, len)) = self.tail {
            let mut copy = File::create_new(path)?;
            let copied = std::io::copy(&mut source.take(len), &mut copy)?;
            if copied != len {
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
            }
            copy.sync_all()?;
        }
        #[cfg(unix)]
        File::open(&self.dir)?.sync_all()?;
        Ok(self.end)
    }
}

impl PartitionLog {
    /// Starts a copy of the events up to `at`, or of all events, in the new directory `dir`.
    ///
    /// Closed segments never change, so both partitions share them on disk. The last segment of
    /// the fork is always its own, because the fork appends to it.
    ///
    /// # Errors
    /// Returns I/O or decoding errors.
    pub fn begin_fork(&self, dir: &Path, at: Option<u64>) -> LogResult<ForkCopy> {
        fs::create_dir_all(dir)?;
        let end = at.unwrap_or(u64::MAX);
        let mut included: Vec<_> = self
            .segments
            .iter()
            .filter(|s| s.first_sequence.is_some_and(|first| first <= end))
            .collect();
        let Some(last) = included.pop() else {
            return Ok(ForkCopy {
                dir: dir.to_owned(),
                tail: None,
                end: 0,
            });
        };
        let target = |path: &Path| dir.join(path.file_name().unwrap_or_default());
        for segment in included {
            let copy = target(&segment.seg_path);
            // Some filesystems have no hard links.
            if fs::hard_link(&segment.seg_path, &copy).is_err() {
                fs::copy(&segment.seg_path, &copy)?;
                File::open(&copy)?.sync_all()?;
            }
        }
        let mut file = File::open(&last.seg_path)?;
        let (mut len, mut end_sequence) = (last.size_bytes, last.last_sequence);
        if last.last_sequence > end {
            len = last.start_offset(&mut file, end);
            end_sequence = 0;
            file.seek(SeekFrom::Start(len))?;
            while let Some((record, size)) = read_next_record(&mut file)? {
                if record.sequence > end {
                    break;
                }
                len += size;
                end_sequence = record.sequence;
            }
        }
        file.rewind()?;
        Ok(ForkCopy {
            dir: dir.to_owned(),
            tail: Some((file, target(&last.seg_path), len)),
            end: end_sequence,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::super::{FsyncPolicy, LogRecord, SegmentOptions};
    use super::*;

    fn append(log: &mut PartitionLog, text: &str) {
        let record = LogRecord {
            key: bytes::Bytes::new(),
            headers: bytes::Bytes::new(),
            payload: text.to_owned().into(),
            timestamp_ns: 1,
            ttl_ms: 0,
            deliver_at_ns: 0,
        };
        let next = log.next_sequence();
        log.append_batch(0, next, FsyncPolicy::Os, &[record])
            .unwrap();
    }

    fn texts(log: &PartitionLog) -> Vec<String> {
        let records = log.read(0, usize::MAX, usize::MAX).unwrap();
        let text = |r: crate::StoredRecord| String::from_utf8(r.payload.to_vec()).unwrap();
        records.into_iter().map(text).collect()
    }

    /// Every cut, including those on a segment boundary, leaves two independent logs.
    #[test]
    fn a_fork_and_its_source_never_share_a_writable_segment() {
        let root = tempfile::tempdir().unwrap();
        let options = SegmentOptions {
            max_segment_bytes: 300,
            index_interval_bytes: 100,
            ..SegmentOptions::default()
        };
        let source_dir = root.path().join("source");
        let mut source = PartitionLog::open(source_dir.clone(), options).unwrap();
        for n in 1..=12 {
            append(&mut source, &format!("event-{n}"));
        }
        assert!(source.segments.len() > 2);
        let mut expected = texts(&source);
        for at in 0..=13_u64 {
            let dir = root.path().join(at.to_string());
            let cut = usize::try_from(at.min(expected.len() as u64)).unwrap();
            let end = source.begin_fork(&dir, Some(at)).unwrap().finish().unwrap();
            assert_eq!(end, cut as u64);
            let mut fork = PartitionLog::open(dir.clone(), options).unwrap();
            append(&mut fork, "only in the fork");
            append(&mut source, "only in the source");
            let mut forked = expected[..cut].to_vec();
            forked.push("only in the fork".into());
            expected.push("only in the source".into());
            drop(fork);
            assert_eq!(texts(&PartitionLog::open(dir, options).unwrap()), forked);
            assert_eq!(texts(&source), expected);
        }
        // A fork keeps the events that its source deletes.
        let dir = root.path().join("kept");
        source.begin_fork(&dir, None).unwrap().finish().unwrap();
        drop(source);
        fs::remove_dir_all(source_dir).unwrap();
        assert_eq!(texts(&PartitionLog::open(dir, options).unwrap()), expected);
    }
}
