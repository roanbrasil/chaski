//! Local append-only state snapshots. Preserve command boundaries for old peers.
use super::durable::{TABLE, err};
use super::{
    DedupKey, FsyncPolicy, LogResult, RaftCommand, RaftEntry, RaftNode, ReplicatedRecord, StreamId,
};
use redb::{ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use std::sync::atomic::Ordering;

pub(super) const PAGES: TableDefinition<'_, u64, &[u8]> = TableDefinition::new("raft_snapshot_v1");

#[derive(Serialize, Deserialize)]
struct Header {
    term: u64,
    index: u64,
    stream: StreamId,
    partition: u32,
    fsync: FsyncPolicy,
    records: Vec<(usize, usize, usize, i64, u64, i64)>,
    /// Fields added with the replicated apply path. Pages written before it decode with defaults.
    #[serde(default)]
    context: Option<String>,
    #[serde(default)]
    dedup: Option<DedupKey>,
    /// `(kind, body)` of a control command. An append has none.
    #[serde(default)]
    control: Option<(String, String)>,
}
fn encode(entry: &RaftEntry) -> LogResult<Vec<u8>> {
    let (header, records): (Header, &[ReplicatedRecord]) = match &entry.command {
        RaftCommand::AppendBatch {
            stream,
            partition,
            fsync,
            records,
            context,
            dedup,
        } => (
            Header {
                term: entry.term,
                index: entry.index,
                stream: stream.clone(),
                partition: *partition,
                fsync: *fsync,
                records: records
                    .iter()
                    .map(|r| {
                        (
                            r.key.len(),
                            r.headers.len(),
                            r.payload.len(),
                            r.timestamp_ns,
                            r.ttl_ms,
                            r.deliver_at_ns,
                        )
                    })
                    .collect(),
                context: context.clone(),
                dedup: dedup.clone(),
                control: None,
            },
            records,
        ),
        RaftCommand::Control { kind, body } => (
            Header {
                term: entry.term,
                index: entry.index,
                stream: StreamId::new("", ""),
                partition: 0,
                fsync: FsyncPolicy::default(),
                records: Vec::new(),
                context: None,
                dedup: None,
                control: Some((kind.clone(), body.clone())),
            },
            &[],
        ),
    };
    let mut bytes = serde_json::to_vec(&header).map_err(err)?;
    bytes.push(b'\n');
    for r in records {
        bytes.extend_from_slice(&r.key);
        bytes.extend_from_slice(&r.headers);
        bytes.extend_from_slice(&r.payload);
    }
    Ok(bytes)
}
fn decode(data: &[u8]) -> LogResult<RaftEntry> {
    let end = data
        .iter()
        .position(|&b| b == b'\n')
        .ok_or_else(|| err("snapshot header missing"))?;
    let h: Header = serde_json::from_slice(&data[..end]).map_err(err)?;
    let mut rest = &data[end + 1..];
    let mut take = |len| {
        let (v, tail) = rest
            .split_at_checked(len)
            .ok_or_else(|| err("truncated snapshot"))?;
        rest = tail;
        Ok::<_, crate::LogError>(v.to_vec())
    };
    let mut records = Vec::new();
    for (k, a, b, timestamp_ns, ttl_ms, deliver_at_ns) in h.records {
        records.push(ReplicatedRecord {
            key: take(k)?,
            headers: take(a)?,
            payload: take(b)?,
            timestamp_ns,
            ttl_ms,
            deliver_at_ns,
        });
    }
    if !rest.is_empty() {
        return Err(err("snapshot trailing bytes"));
    }
    let command = match h.control {
        Some((kind, body)) => RaftCommand::Control { kind, body },
        None => RaftCommand::AppendBatch {
            stream: h.stream,
            partition: h.partition,
            fsync: h.fsync,
            records,
            context: h.context,
            dedup: h.dedup,
        },
    };
    Ok(RaftEntry {
        term: h.term,
        index: h.index,
        command,
    })
}

pub(super) fn restore(tx: &redb::WriteTransaction, base: u64) -> LogResult<Vec<RaftEntry>> {
    let table = tx.open_table(PAGES).map_err(err)?;
    let mut log = Vec::new();
    for row in table.iter().map_err(err)? {
        let (key, value) = row.map_err(err)?;
        let entry = decode(value.value())?;
        if entry.index != key.value() || entry.index != base + log.len() as u64 + 1 {
            return Err(err("snapshot index mismatch"));
        }
        log.push(entry);
    }
    Ok(log)
}

impl RaftNode {
    /// Replace up to 256 applied JSON commands with binary snapshot pages atomically.
    /// Returns the last included index. Retains in-memory commands for follower catch-up.
    ///
    /// # Errors
    /// Requires a healthy persistent node and writable storage.
    pub async fn checkpoint(&self) -> LogResult<u64> {
        let st = self.state.lock().await;
        let db = self
            .journal
            .as_ref()
            .ok_or_else(|| err("no durable journal"))?;
        if self.faulted.load(Ordering::Acquire) {
            return Err(err("faulted node"));
        }
        let tx = db.begin_write().map_err(err)?;
        let last = {
            let mut table = tx.open_table(TABLE).map_err(err)?;
            let mut pages = tx.open_table(PAGES).map_err(err)?;
            let prev = pages
                .last()
                .map_err(err)?
                .map_or(0, |(k, _)| k.value())
                .max(st.base);
            let last = st
                .last_applied
                .min(st.commit_index)
                .min(prev.saturating_add(256));
            if last < prev {
                return Err(err("snapshot ahead of applied state"));
            }
            for index in prev + 1..=last {
                let entry = st
                    .pos(index)
                    .and_then(|pos| st.log.get(pos))
                    .ok_or_else(|| err("missing applied entry"))?;
                let bytes = encode(entry)?;
                pages.insert(index, bytes.as_slice()).map_err(err)?;
                if table.remove(index).map_err(err)?.is_none() {
                    return Err(err("missing journal suffix"));
                }
            }
            last
        };
        tx.commit().map_err(err)?;
        Ok(last)
    }
}
