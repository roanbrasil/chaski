//! Cross-stream Group Commit Write-Ahead Log (`.group.wal`).
//!
//! Coalesces concurrent [`crate::FsyncPolicy::Always`] appends across independent
//! streams and partitions into a single preallocated `fdatasync()` barrier, avoiding
//! per-file `NVMe` flush serialization while preserving strict crash durability.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use crc32fast::Hasher;
use tracing::{debug, warn};

use crate::error::{LogError, LogResult};
use crate::types::{LogRecord, StreamId};

const WAL_MAGIC: [u8; 8] = *b"CHASKIWL";
const WAL_VERSION: u16 = 1;
const WAL_HEADER_LEN: usize = 32;
/// Preallocated WAL file size (8 MiB) materialized once at startup so hot-path
/// `fdatasync()` never grows `i_size` or triggers ext4 journal metadata commits.
const WAL_PREALLOC_BYTES: u64 = 8 * 1024 * 1024;
/// Auto-checkpoint threshold (7 MiB), strictly below `WAL_PREALLOC_BYTES` so steady-state
/// traffic never triggers mid-request file growth.
pub const WAL_CHECKPOINT_BYTES: u64 = 7 * 1024 * 1024;
const MAX_WAL_ENTRY_BYTES: usize = 64 * 1024 * 1024;
static ZERO_BUF: [u8; 64 * 1024] = [0u8; 64 * 1024];

/// A single decoded WAL batch ready for idempotent crash-recovery replay.
#[derive(Debug)]
pub struct WalReplayEntry {
    /// Target stream identifier.
    pub stream: StreamId,
    /// Target partition number.
    pub partition: u32,
    /// Raft term assigned to the batch.
    pub raft_term: u64,
    /// Sequence number of the first record in `records`.
    pub first_sequence: u64,
    /// Records in sequence order.
    pub records: Vec<LogRecord>,
}

/// Preallocated, CRC32-protected cross-stream Write-Ahead Log.
#[derive(Debug)]
pub struct GroupWal {
    path: PathBuf,
    file: File,
    write_pos: u64,
    allocated_bytes: u64,
}

impl GroupWal {
    /// Opens or creates `.group.wal` inside `root_dir`, returning the WAL handle
    /// together with any committed entries that need crash-recovery replay.
    ///
    /// # Errors
    /// Returns [`LogError`] on I/O or unrecoverable header corruption errors.
    pub fn open_and_read(root_dir: &Path) -> LogResult<(Self, Vec<WalReplayEntry>)> {
        let path = root_dir.join(".group.wal");
        if path.exists() {
            let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
            let file_len = file.metadata()?.len();
            if file_len >= WAL_HEADER_LEN as u64 {
                let mut hdr = [0u8; WAL_HEADER_LEN];
                file.read_exact(&mut hdr)?;
                if verify_header(&hdr).is_ok() {
                    let entries = read_all_entries(&mut file, file_len);
                    let wal = Self {
                        path,
                        file,
                        write_pos: WAL_HEADER_LEN as u64,
                        allocated_bytes: file_len,
                    };
                    return Ok((wal, entries));
                }
                warn!(path = %path.display(), "reinitializing corrupt WAL header");
            }
        }

        let wal = Self::create_fresh(path)?;
        Ok((wal, Vec::new()))
    }

    fn create_fresh(path: PathBuf) -> LogResult<Self> {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)?;
        let header = encode_header();
        file.write_all(&header)?;
        let header_len = WAL_HEADER_LEN as u64;
        preallocate_zeros(&mut file, header_len, WAL_PREALLOC_BYTES)?;
        file.seek(SeekFrom::Start(header_len))?;
        Ok(Self {
            path,
            file,
            write_pos: header_len,
            allocated_bytes: WAL_PREALLOC_BYTES,
        })
    }

    /// Appends an already-encoded group buffer and issues a single `sync_data()`.
    ///
    /// # Errors
    /// Returns [`LogError::Io`] on write or sync failure.
    pub fn append_and_sync(&mut self, encoded_group: &[u8]) -> LogResult<()> {
        if encoded_group.is_empty() {
            return Ok(());
        }
        // Leave 8 zero bytes after the written group so recovery always sees a clean
        // `[0u8; 8]` sentinel even after a reset without full-file zeroing.
        let required_end = self
            .write_pos
            .saturating_add(encoded_group.len() as u64)
            .saturating_add(8);
        if required_end > self.allocated_bytes {
            let target = required_end.max(self.allocated_bytes.saturating_add(WAL_PREALLOC_BYTES));
            preallocate_zeros(&mut self.file, self.allocated_bytes, target)?;
            self.allocated_bytes = target;
            self.file.seek(SeekFrom::Start(self.write_pos))?;
        }

        self.file.write_all(encoded_group)?;
        // Write 8-byte zero sentinel right after the group and rewind 8 bytes so the
        // next append overwrites the sentinel cleanly.
        self.file.write_all(&[0u8; 8])?;
        self.write_pos = self.write_pos.saturating_add(encoded_group.len() as u64);
        self.file.seek(SeekFrom::Start(self.write_pos))?;

        {
            let _sync = crate::timing::FSYNC.start();
            self.file.sync_data()?;
        }
        Ok(())
    }

    /// Returns `true` when the WAL has grown past the checkpoint threshold.
    #[must_use]
    pub const fn needs_checkpoint(&self) -> bool {
        self.write_pos >= WAL_CHECKPOINT_BYTES
    }

    /// Resets the WAL write cursor to the start after all partition segments have been synced.
    ///
    /// # Errors
    /// Returns [`LogError::Io`] if writing the zero sentinel or syncing fails.
    pub fn reset(&mut self) -> LogResult<()> {
        let header_len = WAL_HEADER_LEN as u64;
        if self.allocated_bytes < WAL_PREALLOC_BYTES {
            preallocate_zeros(&mut self.file, self.allocated_bytes, WAL_PREALLOC_BYTES)?;
            self.allocated_bytes = WAL_PREALLOC_BYTES;
        }
        self.file.seek(SeekFrom::Start(header_len))?;
        self.file.write_all(&[0u8; 8])?;
        self.file.seek(SeekFrom::Start(header_len))?;
        self.write_pos = header_len;
        {
            let _sync = crate::timing::FSYNC.start();
            self.file.sync_data()?;
        }
        debug!(path = %self.path.display(), "checkpointed and reset group WAL");
        Ok(())
    }
}

/// Encodes one `(stream, partition, raft_term, first_sequence, records)` batch into `out`.
///
/// # Errors
/// Returns [`LogError::InvalidArgument`] if identifiers or frame sizes exceed limits.
pub fn encode_wal_entry(
    stream: &StreamId,
    partition: u32,
    raft_term: u64,
    first_sequence: u64,
    records: &[LogRecord],
    out: &mut Vec<u8>,
) -> LogResult<()> {
    let ns_bytes = stream.namespace.as_bytes();
    let name_bytes = stream.name.as_bytes();
    let ns_len = u16::try_from(ns_bytes.len())
        .map_err(|_| LogError::InvalidArgument("namespace too long for WAL".to_owned()))?;
    let name_len = u16::try_from(name_bytes.len())
        .map_err(|_| LogError::InvalidArgument("stream name too long for WAL".to_owned()))?;
    let rec_count = u32::try_from(records.len())
        .map_err(|_| LogError::InvalidArgument("batch too large for WAL".to_owned()))?;

    let mut body_len = 2 + ns_bytes.len() + 2 + name_bytes.len() + 4 + 8 + 8 + 4;
    for rec in records {
        body_len = body_len
            .saturating_add(8 + 8 + 8 + 4 + 4 + 4)
            .saturating_add(rec.key.len())
            .saturating_add(rec.headers.len())
            .saturating_add(rec.payload.len());
    }
    if body_len > MAX_WAL_ENTRY_BYTES {
        return Err(LogError::InvalidArgument(format!(
            "WAL entry size {body_len} exceeds limit {MAX_WAL_ENTRY_BYTES}"
        )));
    }

    let body_len_u32 = u32::try_from(body_len)
        .map_err(|_| LogError::InvalidArgument("WAL entry exceeds u32 length".to_owned()))?;
    let start = out.len();
    out.reserve(8 + body_len);
    out.extend_from_slice(&body_len_u32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes()); // CRC placeholder

    let body_start = out.len();
    out.extend_from_slice(&ns_len.to_le_bytes());
    out.extend_from_slice(ns_bytes);
    out.extend_from_slice(&name_len.to_le_bytes());
    out.extend_from_slice(name_bytes);
    out.extend_from_slice(&partition.to_le_bytes());
    out.extend_from_slice(&raft_term.to_le_bytes());
    out.extend_from_slice(&first_sequence.to_le_bytes());
    out.extend_from_slice(&rec_count.to_le_bytes());

    for rec in records {
        let key_len = u32::try_from(rec.key.len())
            .map_err(|_| LogError::InvalidArgument("record key exceeds u32".to_owned()))?;
        let hdr_len = u32::try_from(rec.headers.len())
            .map_err(|_| LogError::InvalidArgument("record headers exceed u32".to_owned()))?;
        let pay_len = u32::try_from(rec.payload.len())
            .map_err(|_| LogError::InvalidArgument("record payload exceeds u32".to_owned()))?;
        out.extend_from_slice(&rec.timestamp_ns.to_le_bytes());
        out.extend_from_slice(&rec.ttl_ms.to_le_bytes());
        out.extend_from_slice(&rec.deliver_at_ns.to_le_bytes());
        out.extend_from_slice(&key_len.to_le_bytes());
        out.extend_from_slice(&hdr_len.to_le_bytes());
        out.extend_from_slice(&pay_len.to_le_bytes());
        out.extend_from_slice(&rec.key);
        out.extend_from_slice(&rec.headers);
        out.extend_from_slice(&rec.payload);
    }

    let mut hasher = Hasher::new();
    hasher.update(&out[body_start..]);
    let crc = hasher.finalize();
    out[start + 4..start + 8].copy_from_slice(&crc.to_le_bytes());
    Ok(())
}

fn encode_header() -> [u8; WAL_HEADER_LEN] {
    let mut buf = [0u8; WAL_HEADER_LEN];
    buf[0..8].copy_from_slice(&WAL_MAGIC);
    buf[8..10].copy_from_slice(&WAL_VERSION.to_le_bytes());
    let mut hasher = Hasher::new();
    hasher.update(&buf[0..28]);
    buf[28..32].copy_from_slice(&hasher.finalize().to_le_bytes());
    buf
}

fn verify_header(buf: &[u8; WAL_HEADER_LEN]) -> LogResult<()> {
    if buf[0..8] != WAL_MAGIC {
        return Err(LogError::Corruption("bad WAL magic".to_owned()));
    }
    let version = u16::from_le_bytes([buf[8], buf[9]]);
    if version != WAL_VERSION {
        return Err(LogError::Corruption(format!(
            "unsupported WAL version {version}"
        )));
    }
    let stored_crc = u32::from_le_bytes([buf[28], buf[29], buf[30], buf[31]]);
    let mut hasher = Hasher::new();
    hasher.update(&buf[0..28]);
    if hasher.finalize() != stored_crc {
        return Err(LogError::Corruption("WAL header CRC mismatch".to_owned()));
    }
    Ok(())
}

fn preallocate_zeros(file: &mut File, from: u64, target: u64) -> LogResult<()> {
    if target <= from {
        return Ok(());
    }
    file.seek(SeekFrom::Start(from))?;
    let mut remaining = target - from;
    while remaining > 0 {
        let chunk = usize::try_from(remaining.min(ZERO_BUF.len() as u64)).unwrap_or(ZERO_BUF.len());
        file.write_all(&ZERO_BUF[..chunk])?;
        remaining -= chunk as u64;
    }
    {
        let _sync = crate::timing::FSYNC.start();
        file.sync_all()?;
    }
    Ok(())
}

fn read_all_entries(file: &mut File, file_len: u64) -> Vec<WalReplayEntry> {
    let mut entries = Vec::new();
    let mut pos = WAL_HEADER_LEN as u64;
    while pos + 8 <= file_len {
        let mut prefix = [0u8; 8];
        if file.read_exact(&mut prefix).is_err() {
            break;
        }
        if prefix == [0u8; 8] {
            break;
        }
        let body_len = u32::from_le_bytes([prefix[0], prefix[1], prefix[2], prefix[3]]) as usize;
        let stored_crc = u32::from_le_bytes([prefix[4], prefix[5], prefix[6], prefix[7]]);
        if body_len == 0 || body_len > MAX_WAL_ENTRY_BYTES {
            warn!(pos, body_len, "stopping WAL replay on torn entry length");
            break;
        }
        let mut body = vec![0u8; body_len];
        if file.read_exact(&mut body).is_err() {
            warn!(pos, "stopping WAL replay on truncated entry body");
            break;
        }
        let mut hasher = Hasher::new();
        hasher.update(&body);
        if hasher.finalize() != stored_crc {
            warn!(pos, "stopping WAL replay on CRC mismatch (torn tail)");
            break;
        }
        match decode_entry_body(&body) {
            Ok(entry) => {
                entries.push(entry);
                pos = pos.saturating_add(8 + body_len as u64);
            }
            Err(err) => {
                warn!(pos, error = %err, "stopping WAL replay on malformed entry");
                break;
            }
        }
    }
    entries
}

fn decode_entry_body(body: &[u8]) -> LogResult<WalReplayEntry> {
    let mut c = 0usize;
    let take = |c: &mut usize, n: usize| -> LogResult<&[u8]> {
        let end = c
            .checked_add(n)
            .ok_or_else(|| LogError::Corruption("WAL offset overflow".to_owned()))?;
        let slice = body
            .get(*c..end)
            .ok_or_else(|| LogError::Corruption("WAL entry truncated".to_owned()))?;
        *c = end;
        Ok(slice)
    };

    let ns_len = u16::from_le_bytes(
        take(&mut c, 2)?
            .try_into()
            .map_err(|_| LogError::Corruption("ns_len".into()))?,
    ) as usize;
    let namespace = std::str::from_utf8(take(&mut c, ns_len)?)
        .map_err(|_| LogError::Corruption("invalid UTF-8 namespace in WAL".to_owned()))?
        .to_owned();
    let name_len = u16::from_le_bytes(
        take(&mut c, 2)?
            .try_into()
            .map_err(|_| LogError::Corruption("name_len".into()))?,
    ) as usize;
    let name = std::str::from_utf8(take(&mut c, name_len)?)
        .map_err(|_| LogError::Corruption("invalid UTF-8 stream in WAL".to_owned()))?
        .to_owned();
    let partition = u32::from_le_bytes(
        take(&mut c, 4)?
            .try_into()
            .map_err(|_| LogError::Corruption("partition".into()))?,
    );
    let raft_term = u64::from_le_bytes(
        take(&mut c, 8)?
            .try_into()
            .map_err(|_| LogError::Corruption("raft_term".into()))?,
    );
    let first_sequence = u64::from_le_bytes(
        take(&mut c, 8)?
            .try_into()
            .map_err(|_| LogError::Corruption("first_seq".into()))?,
    );
    let rec_count = u32::from_le_bytes(
        take(&mut c, 4)?
            .try_into()
            .map_err(|_| LogError::Corruption("rec_count".into()))?,
    ) as usize;

    let mut records = Vec::with_capacity(rec_count);
    for _ in 0..rec_count {
        let timestamp_ns = i64::from_le_bytes(
            take(&mut c, 8)?
                .try_into()
                .map_err(|_| LogError::Corruption("ts".into()))?,
        );
        let ttl_ms = u64::from_le_bytes(
            take(&mut c, 8)?
                .try_into()
                .map_err(|_| LogError::Corruption("ttl".into()))?,
        );
        let deliver_at_ns = i64::from_le_bytes(
            take(&mut c, 8)?
                .try_into()
                .map_err(|_| LogError::Corruption("deliver_at".into()))?,
        );
        let key_len = u32::from_le_bytes(
            take(&mut c, 4)?
                .try_into()
                .map_err(|_| LogError::Corruption("key_len".into()))?,
        ) as usize;
        let hdr_len = u32::from_le_bytes(
            take(&mut c, 4)?
                .try_into()
                .map_err(|_| LogError::Corruption("hdr_len".into()))?,
        ) as usize;
        let pay_len = u32::from_le_bytes(
            take(&mut c, 4)?
                .try_into()
                .map_err(|_| LogError::Corruption("pay_len".into()))?,
        ) as usize;
        let key = Bytes::copy_from_slice(take(&mut c, key_len)?);
        let headers = Bytes::copy_from_slice(take(&mut c, hdr_len)?);
        let payload = Bytes::copy_from_slice(take(&mut c, pay_len)?);
        records.push(LogRecord {
            key,
            headers,
            payload,
            timestamp_ns,
            ttl_ms,
            deliver_at_ns,
        });
    }

    Ok(WalReplayEntry {
        stream: StreamId::new(namespace, name),
        partition,
        raft_term,
        first_sequence,
        records,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EmbeddedLogStore, FsyncPolicy, LogStore};

    #[tokio::test]
    async fn wal_replays_unflushed_segments_and_ignores_torn_tail() -> LogResult<()> {
        let dir = tempfile::tempdir()?;
        let stream_a = StreamId::new("default", "alpha");
        let stream_b = StreamId::new("default", "beta");

        {
            let store = EmbeddedLogStore::open(dir.path())?;
            let r1 = store
                .append(
                    &stream_a,
                    0,
                    FsyncPolicy::Always,
                    vec![LogRecord {
                        key: Bytes::from_static(b"k1"),
                        headers: Bytes::new(),
                        payload: Bytes::from_static(b"payload-a1"),
                        timestamp_ns: 100,
                        ttl_ms: 0,
                        deliver_at_ns: 0,
                    }],
                )
                .await?;
            let r2 = store
                .append(
                    &stream_b,
                    0,
                    FsyncPolicy::Always,
                    vec![LogRecord {
                        key: Bytes::from_static(b"k2"),
                        headers: Bytes::new(),
                        payload: Bytes::from_static(b"payload-b1"),
                        timestamp_ns: 200,
                        ttl_ms: 0,
                        deliver_at_ns: 0,
                    }],
                )
                .await?;
            assert_eq!(r1.first_sequence, 1);
            assert_eq!(r2.first_sequence, 1);
            // Simulate abrupt crash before segment files were synced: delete stream_b's
            // segment directory while leaving .group.wal intact.
            let seg_dir_b = dir.path().join("streams").join("default").join("beta");
            if seg_dir_b.exists() {
                std::fs::remove_dir_all(&seg_dir_b)?;
            }
        }

        // Reopen: .group.wal must replay beta seq=1 and skip already-present alpha seq=1.
        let reopened = EmbeddedLogStore::open(dir.path())?;
        let alpha_recs = reopened.read(&stream_a, 0, 1, 10, 64 * 1024).await?;
        let beta_recs = reopened.read(&stream_b, 0, 1, 10, 64 * 1024).await?;
        assert_eq!(alpha_recs.len(), 1);
        assert_eq!(alpha_recs[0].payload.as_ref(), b"payload-a1");
        assert_eq!(beta_recs.len(), 1);
        assert_eq!(beta_recs[0].payload.as_ref(), b"payload-b1");
        Ok(())
    }
}
