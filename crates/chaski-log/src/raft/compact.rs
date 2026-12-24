//! Dropping applied entries from the front of the log.
//!
//! Recovery rebuilds two things by walking the log: the dedup table and the next sequence of each
//! `(stream, partition)`. Entries that are dropped no longer take part in that walk, so their
//! contribution is folded into a [`Prefix`] that is stored with the new base, in the same
//! transaction that removes them.
use super::durable::{TABLE, blocking, err};
use super::snapshot::PAGES;
use super::{
    AppendReceipt, LogResult, RaftCommand, RaftEntry, RaftNode, RaftRole, RaftState, StreamId,
};
use redb::{ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::Ordering;

const PREFIX: TableDefinition<'_, u64, &str> = TableDefinition::new("raft_prefix_v1");

/// What the dropped entries contributed to the state recovery rebuilds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Prefix {
    /// Next sequence of each partition after the dropped entries.
    pub(super) cursors: HashMap<(StreamId, u32), u64>,
    /// Receipt and digest of the first stored append per `(stream, key)`.
    pub(super) dedup: HashMap<(StreamId, String), (AppendReceipt, String)>,
}

impl Prefix {
    /// Applies one dropped entry with the same rule as the live apply path and as recovery:
    /// the first append with a dedup key stores, later ones repeat and take no sequences.
    fn fold(&mut self, entry: &RaftEntry) {
        let RaftCommand::AppendBatch {
            stream,
            partition,
            records,
            dedup,
            ..
        } = &entry.command
        else {
            return;
        };
        if let Some(d) = dedup
            && self.dedup.contains_key(&(stream.clone(), d.key.clone()))
        {
            return;
        }
        let cursor = self
            .cursors
            .entry((stream.clone(), *partition))
            .or_insert(1);
        let first = *cursor;
        let count = records.len() as u64;
        *cursor += count;
        if let Some(d) = dedup {
            self.dedup.insert(
                (stream.clone(), d.key.clone()),
                (
                    AppendReceipt {
                        partition: *partition,
                        raft_term: 0,
                        first_sequence: first,
                        last_sequence: first + count.saturating_sub(1),
                        timestamp_ns: records.last().map_or(0, |r| r.timestamp_ns),
                    },
                    d.digest.clone(),
                ),
            );
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Stored {
    base: u64,
    base_term: u64,
    cursors: Vec<(StreamId, u32, u64)>,
    /// `(stream, key, partition, first, last, timestamp_ns, digest)`.
    dedup: Vec<(StreamId, String, u32, u64, u64, i64, String)>,
}

fn encode(base: u64, base_term: u64, prefix: &Prefix) -> LogResult<String> {
    serde_json::to_string(&Stored {
        base,
        base_term,
        cursors: prefix
            .cursors
            .iter()
            .map(|((s, p), n)| (s.clone(), *p, *n))
            .collect(),
        dedup: prefix
            .dedup
            .iter()
            .map(|((s, k), (r, d))| {
                (
                    s.clone(),
                    k.clone(),
                    r.partition,
                    r.first_sequence,
                    r.last_sequence,
                    r.timestamp_ns,
                    d.clone(),
                )
            })
            .collect(),
    })
    .map_err(err)
}

/// Reads the stored base and prefix; `(0, 0, empty)` when nothing was ever dropped.
pub(super) fn load(tx: &redb::WriteTransaction) -> LogResult<(u64, u64, Prefix)> {
    let table = tx.open_table(PREFIX).map_err(err)?;
    let Some(row) = table.get(0).map_err(err)? else {
        return Ok((0, 0, Prefix::default()));
    };
    let s: Stored = serde_json::from_str(row.value()).map_err(err)?;
    let prefix = Prefix {
        cursors: s
            .cursors
            .into_iter()
            .map(|(stream, p, n)| ((stream, p), n))
            .collect(),
        dedup: s
            .dedup
            .into_iter()
            .map(
                |(stream, key, partition, first, last, timestamp_ns, digest)| {
                    (
                        (stream, key),
                        (
                            AppendReceipt {
                                partition,
                                raft_term: 0,
                                first_sequence: first,
                                last_sequence: last,
                                timestamp_ns,
                            },
                            digest,
                        ),
                    )
                },
            )
            .collect(),
    };
    Ok((s.base, s.base_term, prefix))
}

impl RaftNode {
    /// Drops applied entries up to `upto` (inclusive) from the front of the log, in memory and in
    /// the journal. Returns the new base, which can be lower than `upto`: only entries that are
    /// committed, applied and durable on this node go.
    ///
    /// On a leader it refuses while any member has not matched `upto`. A follower cannot know
    /// that, so the caller guarantees that no member will need these entries again: a node that
    /// is behind the base cannot be caught up until snapshots can be transferred.
    ///
    /// # Errors
    /// Needs a durable, healthy node; fails if a member still needs the entries or the write fails.
    pub async fn compact_through(&self, upto: u64) -> LogResult<u64> {
        let mut st = self.state.lock().await;
        self.compact_locked(&mut st, upto).await
    }

    /// [`Self::compact_through`] for a caller that already holds the state.
    pub(super) async fn compact_locked(&self, st: &mut RaftState, upto: u64) -> LogResult<u64> {
        let db = self
            .journal
            .as_ref()
            .ok_or_else(|| err("no durable journal"))?;
        if self.faulted.load(Ordering::Acquire) {
            return Err(err("faulted node"));
        }
        let upto = upto
            .min(st.last_applied)
            .min(st.commit_index)
            .min(st.durable_index);
        if upto <= st.base {
            return Ok(st.base);
        }
        if st.role == RaftRole::Leader
            && self
                .peers
                .iter()
                .any(|p| st.match_index.get(p).copied().unwrap_or(0) < upto)
        {
            return Err(err("a member still needs these entries"));
        }
        let n = usize::try_from(upto - st.base).map_err(err)?;
        let mut prefix = st.prefix.clone();
        for entry in &st.log[..n] {
            prefix.fold(entry);
        }
        let new_term = st.log[n - 1].term;
        let stored = encode(upto, new_term, &prefix)?;
        let _order = self.journal_lock.lock().await;
        blocking(|| -> LogResult<()> {
            let tx = db.begin_write().map_err(err)?;
            {
                let mut meta = tx.open_table(PREFIX).map_err(err)?;
                meta.insert(0, stored.as_str()).map_err(err)?;
                let mut pages = tx.open_table(PAGES).map_err(err)?;
                let mut journal = tx.open_table(TABLE).map_err(err)?;
                for index in st.base + 1..=upto {
                    pages.remove(index).map_err(err)?;
                    journal.remove(index).map_err(err)?;
                }
            }
            tx.commit().map_err(err)
        })?;
        st.log.drain(..n);
        st.base = upto;
        st.base_term = new_term;
        st.prefix = prefix;
        Ok(upto)
    }
}
