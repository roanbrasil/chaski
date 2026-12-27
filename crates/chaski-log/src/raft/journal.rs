//! Log storage for openraft: vote, entries and purge point in one redb file.
//!
//! openraft calls the storage from one task. Entries become readable in memory at once and reach
//! the disk through a writer thread, which puts everything that is waiting into one commit. A
//! commit confirms the entries it holds; openraft counts them towards the quorum only then.
// openraft declares its storage traits with async functions.
#![allow(clippy::unused_async_trait_impl)]

use std::collections::{HashMap, VecDeque};
use std::fmt::{Debug, Display};
use std::io;
use std::ops::{Bound, RangeBounds};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, PoisonError, mpsc};
use std::time::{Duration, Instant};

use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use redb::{ReadableDatabase, ReadableTable, TableDefinition, TableError};
use serde::{Deserialize, Serialize};
use tokio::sync::{oneshot, watch};

use super::types::{LogId, Membership, TypeConfig, Vote, log_id};
use super::{NodeId, RaftCommand, RaftEntry};
use crate::error::{LogError, LogResult};
use crate::types::{AppendReceipt, StreamId};

const LOG: TableDefinition<'_, u64, &str> = TableDefinition::new("raft_log_v2");
const META: TableDefinition<'_, &str, &str> = TableDefinition::new("raft_meta_v2");
/// Tables of the engine that preceded openraft.
const OLD_LOG: TableDefinition<'_, u64, &str> = TableDefinition::new("consensus_v1");
const OLD_PREFIX: TableDefinition<'_, u64, &str> = TableDefinition::new("raft_prefix_v1");
const OLD_PAGES: TableDefinition<'_, u64, &[u8]> = TableDefinition::new("raft_snapshot_v1");

/// Recent entries kept in memory. Older ones are read back from the journal.
pub(super) const CACHE_BYTES: usize = 64 * 1024 * 1024;
/// Requests that share one journal commit.
const MAX_GROUP: usize = 1024;

/// How long a group waits to become as large as the one before it. The callers of the last group
/// come back one by one, and the first of them would otherwise use up a whole disk sync.
const GROUP_WAIT: Duration = Duration::from_micros(300);
/// How long to wait for a node dropped by this process to release the journal.
const REOPEN_WAIT: Duration = Duration::from_secs(10);

pub(super) fn err(e: impl Display) -> LogError {
    LogError::Raft(e.to_string())
}

fn failed() -> io::Error {
    io::Error::other("consensus storage fault")
}

/// Runs a blocking read without stalling the other tasks of a multi-thread runtime.
fn blocking<T>(work: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(work),
        _ => work(),
    }
}

pub(super) type DedupTable = HashMap<(StreamId, String), (AppendReceipt, String)>;

/// What the purged entries contributed to the state that recovery rebuilds from the log.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Prefix {
    /// Next sequence of each partition after the purged entries.
    pub(super) cursors: HashMap<(StreamId, u32), u64>,
    /// Receipt and digest of the first stored append per `(stream, key)`.
    pub(super) dedup: DedupTable,
}

impl Prefix {
    /// Applies one purged entry with the same rule as the live apply path and as recovery:
    /// the first append with a dedup key stores, later ones repeat and take no sequences. Nor
    /// does an append that asked for another sequence.
    fn fold(&mut self, entry: &RaftEntry) {
        let RaftCommand::AppendBatch {
            stream,
            partition,
            records,
            dedup,
            first: wanted,
            ..
        } = entry.command.as_ref()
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
        if wanted.is_some_and(|wanted| wanted != first) {
            return;
        }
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

/// Purge point and prefix, as stored.
#[derive(Serialize, Deserialize)]
pub(super) struct Purged {
    pub(super) log_id: LogId,
    cursors: Vec<(StreamId, u32, u64)>,
    /// `(stream, key, partition, first, last, timestamp_ns, digest)`.
    dedup: Vec<(StreamId, String, u32, u64, u64, i64, String)>,
}

impl Purged {
    pub(super) fn new(
        log_id: LogId,
        cursors: &HashMap<(StreamId, u32), u64>,
        dedup: &DedupTable,
    ) -> Self {
        Self {
            log_id,
            cursors: cursors
                .iter()
                .map(|((s, p), n)| (s.clone(), *p, *n))
                .collect(),
            dedup: dedup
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
        }
    }

    fn into_parts(self) -> (LogId, Prefix) {
        let receipt = |partition, first_sequence, last_sequence, timestamp_ns| AppendReceipt {
            partition,
            raft_term: 0,
            first_sequence,
            last_sequence,
            timestamp_ns,
        };
        let prefix = Prefix {
            cursors: self
                .cursors
                .into_iter()
                .map(|(stream, p, n)| ((stream, p), n))
                .collect(),
            dedup: self
                .dedup
                .into_iter()
                .map(|(stream, key, p, first, last, at, digest)| {
                    ((stream, key), (receipt(p, first, last, at), digest))
                })
                .collect(),
        };
        (self.log_id, prefix)
    }
}

enum Write {
    Append(Vec<RaftEntry>),
    /// Removes every entry from this index on.
    Truncate(u64),
    Vote(String),
    /// Stores the purge point and removes every entry up to the index.
    Purge(u64, String),
    /// Only makes the commit index durable.
    Commit,
}

enum Done {
    /// Entries up to the index are durable.
    Entries(u64, IOFlushed<TypeConfig>),
    Reply(oneshot::Sender<bool>),
}

#[derive(Debug, Default)]
struct State {
    vote: Option<Vote>,
    committed: Option<LogId>,
    purged: Option<LogId>,
    prefix: Prefix,
    last: Option<LogId>,
    /// The newest entries, without gaps, up to `last`.
    cache: VecDeque<RaftEntry>,
    cache_bytes: usize,
}

impl State {
    fn push(&mut self, entry: RaftEntry) {
        self.cache_bytes += entry.approx_bytes();
        self.last = Some(openraft::entry::RaftEntry::log_id(&entry));
        self.cache.push_back(entry);
    }

    /// Drops the oldest entries above the memory limit that can be read back from the journal.
    fn evict(&mut self, durable: u64, limit: usize) {
        while self.cache_bytes > limit
            && self.cache.len() > 1
            && self.cache.front().is_some_and(|e| e.index <= durable)
        {
            if let Some(entry) = self.cache.pop_front() {
                self.cache_bytes -= entry.approx_bytes();
            }
        }
    }
}

/// The journal of one node. Without a file it keeps everything in memory (tests and demos).
pub(super) struct Journal {
    state: Arc<StdMutex<State>>,
    db: Option<Arc<redb::Database>>,
    writer: Option<mpsc::Sender<(Write, Done)>>,
    /// Highest durable index.
    durable: watch::Sender<u64>,
    fault: Arc<AtomicBool>,
}

impl Debug for Journal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Journal")
            .field("file", &self.db.is_some())
            .field("durable", &*self.durable.borrow())
            .finish_non_exhaustive()
    }
}

/// What a journal held when it was opened.
pub(super) struct Loaded {
    pub(super) journal: Arc<Journal>,
    pub(super) entries: Vec<RaftEntry>,
    pub(super) prefix: Prefix,
}

impl Journal {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A journal without a file.
    pub(super) fn in_memory(membership: &Membership) -> Arc<Self> {
        let mut state = State::default();
        state.push(RaftEntry::bootstrap(membership));
        Arc::new(Self {
            state: Arc::new(StdMutex::new(state)),
            db: None,
            writer: None,
            durable: watch::channel(0).0,
            fault: Arc::default(),
        })
    }

    /// Opens or creates the journal file at `path`. `populated` tells that applied data exists.
    pub(super) async fn open(
        path: &Path,
        node_id: NodeId,
        peers: &[NodeId],
        membership: &Membership,
        populated: bool,
    ) -> LogResult<Loaded> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let started = Instant::now();
        let db = loop {
            match redb::Database::create(path) {
                Ok(db) => break db,
                // openraft stops in the background, so a node dropped by this process can hold
                // the file for a moment.
                Err(redb::DatabaseError::DatabaseAlreadyOpen)
                    if started.elapsed() < REOPEN_WAIT =>
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(e) => return Err(err(e)),
            }
        };
        let identity = serde_json::to_string(&(node_id, peers))?;
        let tx = db.begin_read().map_err(err)?;
        let known = match tx.open_table(META) {
            Ok(table) => table
                .get("node")
                .map_err(err)?
                .map(|v| v.value().to_owned()),
            Err(TableError::TableDoesNotExist(_)) => None,
            Err(e) => return Err(err(e)),
        };
        if let Some(known) = known {
            if known != identity {
                return Err(err("consensus membership mismatch"));
            }
        } else {
            let previous = previous_engine(&tx, path, node_id, peers)?;
            if populated {
                return Err(err("missing consensus journal"));
            }
            create(&db, &identity, previous, membership)?;
        }
        drop(tx);
        Self::load(db)
    }

    fn load(db: redb::Database) -> LogResult<Loaded> {
        let tx = db.begin_read().map_err(err)?;
        let meta = tx.open_table(META).map_err(err)?;
        let mut state = State::default();
        if let Some(row) = meta.get("vote").map_err(err)? {
            state.vote = serde_json::from_str(row.value())?;
        }
        if let Some(row) = meta.get("purged").map_err(err)? {
            let purged: Purged = serde_json::from_str(row.value())?;
            let (log_id, prefix) = purged.into_parts();
            state.purged = Some(log_id);
            state.last = Some(log_id);
            state.prefix = prefix;
        }
        if let Some(row) = meta.get("committed").map_err(err)? {
            state.committed = serde_json::from_str(row.value())?;
        }
        let mut entries = Vec::new();
        let log = tx.open_table(LOG).map_err(err)?;
        for row in log.iter().map_err(err)? {
            let (key, value) = row.map_err(err)?;
            let entry: RaftEntry = serde_json::from_str(value.value())?;
            let next = state.last.map_or(0, |l| l.index + 1);
            if key.value() != next
                || entry.index != next
                || state.last.is_some_and(|l| entry.term < l.leader_id)
            {
                return Err(err("invalid consensus log"));
            }
            entries.push(entry.clone());
            state.push(entry);
            state.evict(u64::MAX, CACHE_BYTES);
        }
        let last = state
            .last
            .ok_or_else(|| err("consensus log without a membership"))?;
        let term = state.vote.map_or(0, |v| v.leader_id().term);
        if last.leader_id.term > term || state.committed.is_some_and(|c| c.index > last.index) {
            return Err(err("invalid consensus log"));
        }
        let prefix = state.prefix.clone();
        drop((log, meta, tx));

        let db = Arc::new(db);
        let durable = watch::channel(last.index).0;
        let (writer, queue) = mpsc::channel();
        let fault = Arc::new(AtomicBool::new(false));
        let state = Arc::new(StdMutex::new(state));
        let shared = Arc::clone(&state);
        let journal = Arc::new(Self {
            state,
            db: Some(Arc::clone(&db)),
            writer: Some(writer),
            durable: durable.clone(),
            fault: Arc::clone(&fault),
        });
        std::thread::Builder::new()
            .name("raft-journal".to_owned())
            .spawn(move || {
                write_loop(&db, &queue, &durable, &fault, || {
                    let state = shared.lock().unwrap_or_else(PoisonError::into_inner);
                    state.committed
                });
            })?;
        Ok(Loaded {
            journal,
            entries,
            prefix,
        })
    }

    pub(super) fn is_durable(&self) -> bool {
        self.db.is_some()
    }

    pub(super) fn durable_index(&self) -> u64 {
        *self.durable.borrow()
    }

    pub(super) fn last_index(&self) -> u64 {
        self.lock().last.map_or(0, |l| l.index)
    }

    /// Index of the last purged entry; 0 while nothing but the membership entry could be gone.
    pub(super) fn base(&self) -> u64 {
        self.lock().purged.map_or(0, |l| l.index)
    }

    pub(super) fn purged(&self) -> Option<LogId> {
        self.lock().purged
    }

    pub(super) fn committed(&self) -> Option<LogId> {
        self.lock().committed
    }

    /// Makes every write wait, like a slow disk, until the result is dropped.
    #[cfg(test)]
    #[allow(clippy::unwrap_used)]
    pub(super) fn stall(&self) -> redb::WriteTransaction {
        self.db.as_ref().unwrap().begin_write().unwrap()
    }

    pub(super) fn vote(&self) -> Option<Vote> {
        self.lock().vote
    }

    /// Waits until `index` is durable here. False after a storage fault.
    pub(super) async fn wait_durable(&self, index: u64) -> bool {
        let mut rx = self.durable.subscribe();
        let fault = &self.fault;
        rx.wait_for(|durable| *durable >= index || fault.load(Ordering::Acquire))
            .await
            .is_ok_and(|durable| *durable >= index)
    }

    async fn write(&self, write: Write) -> io::Result<()> {
        let Some(writer) = &self.writer else {
            return Ok(());
        };
        let (tx, rx) = oneshot::channel();
        writer
            .send((write, Done::Reply(tx)))
            .map_err(|_| failed())?;
        match rx.await {
            Ok(true) => Ok(()),
            _ => Err(failed()),
        }
    }

    /// Makes the commit index durable. It is otherwise written along with the next entry.
    pub(super) async fn sync_commit(&self) -> LogResult<()> {
        Ok(self.write(Write::Commit).await?)
    }

    fn read(&self, start: u64, end: u64, max_bytes: usize) -> io::Result<Vec<RaftEntry>> {
        let mut out = Vec::new();
        let mut bytes = 0usize;
        let mut take = |entry: RaftEntry| {
            bytes += entry.approx_bytes();
            out.push(entry);
            bytes < max_bytes
        };
        let state = self.lock();
        let first = state.purged.map_or(0, |l| l.index + 1);
        let end = end.min(state.last.map_or(0, |l| l.index + 1));
        let start = start.max(first);
        if start >= end {
            return Ok(out);
        }
        let cached = state.cache.front().map_or(end, |e| e.index);
        // Entries in memory, copied before the lock goes: a clone only counts a reference.
        let skip = usize::try_from(start.saturating_sub(cached)).unwrap_or(usize::MAX);
        let recent: Vec<RaftEntry> = state
            .cache
            .iter()
            .skip(skip)
            .take_while(|e| e.index < end)
            .cloned()
            .collect();
        drop(state);
        if start < cached
            && let Some(db) = &self.db
        {
            let older = blocking(|| -> LogResult<bool> {
                let tx = db.begin_read().map_err(err)?;
                let log = tx.open_table(LOG).map_err(err)?;
                for row in log.range(start..end.min(cached)).map_err(err)? {
                    let entry = serde_json::from_str(row.map_err(err)?.1.value())?;
                    if !take(entry) {
                        return Ok(false);
                    }
                }
                Ok(true)
            });
            if !older.map_err(io::Error::other)? {
                return Ok(out);
            }
        }
        for entry in recent {
            if !take(entry) {
                break;
            }
        }
        Ok(out)
    }
}

/// What the engine that preceded openraft left in the file.
#[derive(Clone, Copy)]
enum Previous {
    Absent,
    /// A journal without entries, and the vote to carry over.
    Empty(Option<Vote>),
}

/// Looks for state of the engine that preceded openraft.
///
/// Its log cannot be continued: indexes and terms of openraft's log start from another first
/// entry. A journal that never held an entry has nothing to continue but its term and vote.
fn previous_engine(
    tx: &redb::ReadTransaction,
    path: &Path,
    node_id: NodeId,
    peers: &[NodeId],
) -> LogResult<Previous> {
    let exists = |e: &TableError| !matches!(e, TableError::TableDoesNotExist(_));
    let mut entries = false;
    match tx.open_table(OLD_PREFIX) {
        Ok(t) => entries |= t.first().map_err(err)?.is_some(),
        Err(e) if exists(&e) => return Err(err(e)),
        Err(_) => {}
    }
    match tx.open_table(OLD_PAGES) {
        Ok(t) => entries |= t.first().map_err(err)?.is_some(),
        Err(e) if exists(&e) => return Err(err(e)),
        Err(_) => {}
    }
    let header = match tx.open_table(OLD_LOG) {
        Ok(t) => {
            entries |= t.range(1..).map_err(err)?.next().is_some();
            t.get(0).map_err(err)?.map(|v| v.value().to_owned())
        }
        Err(e) if exists(&e) => return Err(err(e)),
        Err(_) => None,
    };
    if entries {
        return Err(err(format!(
            "{} holds a consensus log written by an earlier Chaski version, which this version \
             cannot read. Nothing was changed: start the earlier version on this data directory, \
             or start this version on an empty one (docs/design/raft-openraft.md)",
            path.display()
        )));
    }
    let Some(header) = header else {
        return Ok(Previous::Absent);
    };
    let (id, members, term, vote, _): (u64, Vec<u64>, u64, Option<u64>, u64) =
        serde_json::from_str(&header)?;
    if id != node_id || members != peers {
        return Err(err("consensus membership mismatch"));
    }
    // A term without a recorded vote becomes a vote for this node: it can then grant that term
    // to nobody else, which is always safe.
    Ok(Previous::Empty(
        (term > 0).then(|| Vote::new(term, vote.unwrap_or(node_id))),
    ))
}

/// Writes the first state of a journal: who this node is and the membership entry.
fn create(
    db: &redb::Database,
    identity: &str,
    previous: Previous,
    membership: &Membership,
) -> LogResult<()> {
    let tx = db.begin_write().map_err(err)?;
    {
        let mut meta = tx.open_table(META).map_err(err)?;
        meta.insert("node", identity).map_err(err)?;
        if let Previous::Empty(vote) = previous {
            if let Some(vote) = vote {
                meta.insert("vote", serde_json::to_string(&vote)?.as_str())
                    .map_err(err)?;
            }
            // The vote moved. An earlier version must not start again from the stale copy.
            let mut old = tx.open_table(OLD_LOG).map_err(err)?;
            old.remove(0).map_err(err)?;
        }
        let mut log = tx.open_table(LOG).map_err(err)?;
        let first = serde_json::to_string(&RaftEntry::bootstrap(membership))?;
        log.insert(0, first.as_str()).map_err(err)?;
    }
    tx.commit().map_err(err)
}

/// Creates the journal of a member that starts from a snapshot: an empty log whose purge point is
/// the last entry in the snapshot.
pub(super) fn create_from_snapshot(
    path: &Path,
    node_id: NodeId,
    peers: &[NodeId],
    vote: &Vote,
    purged: &Purged,
) -> LogResult<()> {
    let db = redb::Database::create(path).map_err(err)?;
    let tx = db.begin_write().map_err(err)?;
    {
        let mut meta = tx.open_table(META).map_err(err)?;
        for (key, value) in [
            ("node", serde_json::to_string(&(node_id, peers))?),
            ("vote", serde_json::to_string(vote)?),
            ("purged", serde_json::to_string(purged)?),
            ("committed", serde_json::to_string(&purged.log_id)?),
        ] {
            meta.insert(key, value.as_str()).map_err(err)?;
        }
        tx.open_table(LOG).map_err(err)?;
    }
    tx.commit().map_err(err)
}

/// Collects what is queued, and waits briefly while the group is smaller than `expected`.
fn gather<T>(queue: &mpsc::Receiver<T>, first: T, expected: usize) -> Vec<T> {
    let until = Instant::now() + GROUP_WAIT;
    let mut group = vec![first];
    while group.len() < MAX_GROUP {
        let next = queue.try_recv().ok().or_else(|| {
            let left = until.saturating_duration_since(Instant::now());
            (group.len() < expected && !left.is_zero())
                .then(|| queue.recv_timeout(left).ok())
                .flatten()
        });
        let Some(next) = next else { break };
        group.push(next);
    }
    group
}

fn write_loop(
    db: &redb::Database,
    queue: &mpsc::Receiver<(Write, Done)>,
    durable: &watch::Sender<u64>,
    fault: &AtomicBool,
    committed: impl Fn() -> Option<LogId>,
) {
    let mut stored = None;
    let mut expected = 1;
    while let Ok(first) = queue.recv() {
        let group = gather(queue, first, expected);
        expected = group.len();
        let commit = committed().filter(|c| Some(*c) != stored);
        let result = if fault.load(Ordering::Acquire) {
            Err(err("consensus storage fault"))
        } else {
            write_group(db, &group, commit)
        };
        if let Err(e) = &result {
            tracing::error!(error = %e, "consensus journal write failed");
            fault.store(true, Ordering::Release);
            durable.send_modify(|_| {});
        }
        let ok = result.is_ok();
        stored = result.ok().flatten().or(stored);
        for (write, done) in group {
            if ok && let Write::Truncate(from) = write {
                durable.send_modify(|d| *d = (*d).min(from.saturating_sub(1)));
            }
            match done {
                Done::Entries(last, callback) => {
                    if ok {
                        durable.send_modify(|d| *d = last);
                    }
                    callback.io_completed(if ok { Ok(()) } else { Err(failed()) });
                }
                Done::Reply(tx) => {
                    let _ = tx.send(ok);
                }
            }
        }
    }
    // The node is gone. Spare the next start the work of finding the last commits again.
    let commit = committed().filter(|c| Some(*c) != stored);
    if commit.is_some()
        && !fault.load(Ordering::Acquire)
        && let Err(e) = write_group(db, &[], commit)
    {
        tracing::warn!(error = %e, "could not record the last commit index");
    }
}

/// Writes the group in one transaction. Returns the commit index it recorded, if any.
fn write_group(
    db: &redb::Database,
    group: &[(Write, Done)],
    mut commit: Option<LogId>,
) -> LogResult<Option<LogId>> {
    let tx = db.begin_write().map_err(err)?;
    {
        let mut log = tx.open_table(LOG).map_err(err)?;
        let mut meta = tx.open_table(META).map_err(err)?;
        for (write, _) in group {
            match write {
                Write::Append(entries) => {
                    for entry in entries {
                        log.insert(entry.index, serde_json::to_string(entry)?.as_str())
                            .map_err(err)?;
                    }
                }
                Write::Truncate(from) => log.retain_in(*from.., |_, _| false).map_err(err)?,
                Write::Vote(vote) => {
                    meta.insert("vote", vote.as_str()).map_err(err)?;
                }
                Write::Purge(upto, purged) => {
                    meta.insert("purged", purged.as_str()).map_err(err)?;
                    log.retain_in(..=*upto, |_, _| false).map_err(err)?;
                }
                Write::Commit => {}
            }
        }
        // A majority without this node may have committed an entry that still waits in the queue.
        // The journal must not name a commit index above the entries it holds.
        let last = log.last().map_err(err)?.map(|row| row.0.value());
        commit = commit.filter(|c| last.is_some_and(|last| c.index <= last));
        if let Some(commit) = commit {
            meta.insert("committed", serde_json::to_string(&commit)?.as_str())
                .map_err(err)?;
        }
    }
    tx.commit().map_err(err)?;
    Ok(commit)
}

/// Handle given to openraft, both as storage and as reader.
#[derive(Debug, Clone)]
pub(super) struct LogStorage {
    pub(super) journal: Arc<Journal>,
    /// Payload bytes one replication read returns at most.
    pub(super) max_batch_bytes: usize,
    /// Size of the recent entries kept in memory.
    pub(super) cache_bytes: usize,
}

impl RaftLogReader<TypeConfig> for LogStorage {
    async fn try_get_log_entries<RB>(&mut self, range: RB) -> io::Result<Vec<RaftEntry>>
    where
        RB: RangeBounds<u64> + Clone + Debug + Send,
    {
        let start = match range.start_bound() {
            Bound::Included(i) => *i,
            Bound::Excluded(i) => i + 1,
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(i) => i + 1,
            Bound::Excluded(i) => *i,
            Bound::Unbounded => u64::MAX,
        };
        self.journal.read(start, end, usize::MAX)
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        Ok(self.journal.vote())
    }

    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> io::Result<Vec<RaftEntry>> {
        self.journal.read(start, end, self.max_batch_bytes)
    }
}

impl RaftLogStorage<TypeConfig> for LogStorage {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        let state = self.journal.lock();
        Ok(LogState {
            last_purged_log_id: state.purged,
            last_log_id: state.last,
        })
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        let json = serde_json::to_string(vote)?;
        self.journal.write(Write::Vote(json)).await?;
        self.journal.lock().vote = Some(*vote);
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> io::Result<()> {
        // Written with the next entry: recovery finds later commits in the applied data.
        self.journal.lock().committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        Ok(self.journal.committed())
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = RaftEntry> + Send,
        I::IntoIter: Send,
    {
        let journal = &self.journal;
        let entries: Vec<RaftEntry> = entries.into_iter().collect();
        let last = {
            let mut state = journal.lock();
            for entry in &entries {
                state.push(entry.clone());
            }
            if journal.is_durable() {
                state.evict(journal.durable_index(), self.cache_bytes);
            }
            state.last.map_or(0, |l| l.index)
        };
        if let Some(writer) = &journal.writer {
            writer
                .send((Write::Append(entries), Done::Entries(last, callback)))
                .map_err(|_| failed())
        } else {
            journal.durable.send_replace(last);
            callback.io_completed(Ok(()));
            Ok(())
        }
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> io::Result<()> {
        if last >= self.journal.lock().last {
            return Ok(());
        }
        let from = last.map_or(0, |l| l.index + 1);
        self.journal.write(Write::Truncate(from)).await?;
        let mut state = self.journal.lock();
        while state.cache.back().is_some_and(|e| e.index >= from) {
            if let Some(entry) = state.cache.pop_back() {
                state.cache_bytes -= entry.approx_bytes();
            }
        }
        state.last = last;
        drop(state);
        if !self.journal.is_durable() {
            let keep = from.saturating_sub(1);
            self.journal.durable.send_modify(|d| *d = (*d).min(keep));
        }
        Ok(())
    }

    async fn purge(&mut self, upto: LogId) -> io::Result<()> {
        let (first, mut prefix) = {
            let state = self.journal.lock();
            (
                state.purged.map_or(0, |l| l.index + 1),
                state.prefix.clone(),
            )
        };
        for entry in self.journal.read(first, upto.index + 1, usize::MAX)? {
            prefix.fold(&entry);
        }
        let stored = serde_json::to_string(&Purged::new(upto, &prefix.cursors, &prefix.dedup))?;
        self.journal.write(Write::Purge(upto.index, stored)).await?;
        let mut state = self.journal.lock();
        while state.cache.front().is_some_and(|e| e.index <= upto.index) {
            if let Some(entry) = state.cache.pop_front() {
                state.cache_bytes -= entry.approx_bytes();
            }
        }
        state.purged = Some(upto);
        state.prefix = prefix;
        if state.last < Some(upto) {
            state.last = Some(upto);
            self.journal
                .durable
                .send_modify(|d| *d = (*d).max(upto.index));
        }
        Ok(())
    }
}

/// The log id of `index`, which `entries` or the purge point must hold.
pub(super) fn log_id_at(entries: &[RaftEntry], purged: Option<LogId>, index: u64) -> LogId {
    entries
        .iter()
        .find(|e| e.index == index)
        .map(openraft::entry::RaftEntry::log_id)
        .or(purged)
        .unwrap_or_else(|| log_id(0, 0))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn a_group_waits_briefly_for_the_writers_of_the_last_one() {
        let (tx, rx) = mpsc::channel();
        assert_eq!(gather(&rx, 1, 1), [1]);
        // Writers that do not come back delay a group once, up to the limit.
        let started = Instant::now();
        assert_eq!(gather(&rx, 1, 3), [1]);
        assert!(started.elapsed() >= GROUP_WAIT);
        // What is queued already joins, even beyond the expected size.
        for i in 2..=5 {
            tx.send(i).unwrap();
        }
        assert_eq!(gather(&rx, 1, 3), [1, 2, 3, 4, 5]);
    }
}
