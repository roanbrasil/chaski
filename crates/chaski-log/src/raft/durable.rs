use super::{
    AppendReceipt, LogError, LogRecord, LogResult, LogStore, RaftCommand, RaftEntry, RaftNode,
    RaftState, StreamId, fault,
};
use redb::{ReadableTable, TableDefinition};
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, atomic::Ordering},
};

pub(super) const TABLE: TableDefinition<'_, u64, &str> = TableDefinition::new("consensus_v1");
pub(super) fn err(e: impl std::fmt::Display) -> LogError {
    LogError::Raft(e.to_string())
}

/// Runs a blocking journal write without stalling the other tasks of a
/// multi-thread runtime. A current-thread runtime writes inline.
pub(super) fn blocking<T>(work: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(work),
        _ => work(),
    }
}

/// Writes the header and, when `from` is set, replaces every entry at or above it.
fn write_journal(
    db: &redb::Database,
    header: &str,
    from: Option<u64>,
    entries: &[Arc<RaftEntry>],
) -> LogResult<()> {
    let tx = db.begin_write().map_err(err)?;
    {
        let mut t = tx.open_table(TABLE).map_err(err)?;
        t.insert(0, header).map_err(err)?;
        if let Some(first) = from {
            loop {
                let last = t.last().map_err(err)?.map_or(0, |(k, _)| k.value());
                if last < first || last == 0 {
                    break;
                }
                t.remove(last).map_err(err)?;
            }
            for entry in entries {
                t.insert(
                    entry.index,
                    serde_json::to_string(entry.as_ref()).map_err(err)?.as_str(),
                )
                .map_err(err)?;
            }
        }
    }
    tx.commit().map_err(err)
}

impl RaftNode {
    /// Attach durable consensus state before exposing this node to peers.
    ///
    /// The journal lives in `root/consensus.redb` and the applied data in `root/streams`.
    ///
    /// # Errors
    /// Rejects a different membership, missing journal or conflicting applied data.
    pub async fn recover(self, root: &Path) -> LogResult<Self> {
        self.recover_at(&root.join("consensus.redb"), &root.join("streams"))
            .await
    }

    /// Attach durable consensus state kept in `journal`, for a store rooted at `streams`.
    ///
    /// # Errors
    /// Rejects a different membership, missing journal or conflicting applied data.
    pub async fn recover_at(mut self, journal: &Path, streams: &Path) -> LogResult<Self> {
        if let Some(parent) = journal.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let populated = streams.read_dir()?.next().transpose()?.is_some();
        let db = redb::Database::create(journal).map_err(err)?;
        let tx = db.begin_write().map_err(err)?;
        {
            let (base, base_term, prefix) = super::compact::load(&tx)?;
            let snapshot = super::snapshot::restore(&tx, base)?;
            let t = tx.open_table(TABLE).map_err(err)?;
            let st = self.state.get_mut();
            st.base = base;
            st.base_term = base_term;
            st.prefix = prefix;
            if let Some(header) = t.get(0).map_err(err)? {
                let (id, peers, term, vote, commit): (u64, Vec<u64>, u64, Option<u64>, u64) =
                    serde_json::from_str(header.value()).map_err(err)?;
                if id != self.node_id || peers != self.peers {
                    return Err(err("consensus membership mismatch"));
                }
                st.current_term = term;
                self.current_term_atomic.store(term, Ordering::Relaxed);
                st.voted_for = vote;
                if snapshot.iter().any(|e| e.term > term) {
                    return Err(err("snapshot exceeds durable progress"));
                }
                // The commit index is persisted lazily. A checkpointed entry was applied,
                // and an entry is applied only after it commits.
                st.commit_index = commit.max(base + snapshot.len() as u64);
                st.log = snapshot.into_iter().map(Arc::new).collect();
                for row in t.range(1..).map_err(err)? {
                    let (key, value) = row.map_err(err)?;
                    let entry: RaftEntry = serde_json::from_str(value.value()).map_err(err)?;
                    if key.value() != st.last_log_index() + 1
                        || entry.index != key.value()
                        || entry.term > term
                    {
                        return Err(err("invalid consensus log"));
                    }
                    st.log.push(Arc::new(entry));
                }
                if commit > st.last_log_index() {
                    return Err(err("invalid commit index"));
                }
                st.durable_index = st.last_log_index();
            } else if populated || !snapshot.is_empty() || base > 0 {
                return Err(err("missing consensus journal"));
            }
        }
        tx.commit().map_err(err)?;
        self.journal = Some(Arc::new(db));
        self.restore_applied().await?;
        {
            let mut st = self.state.lock().await;
            self.persist(&mut st, None).await?;
        }
        Ok(self)
    }

    /// Reconciles the applied data with the journal after a restart.
    ///
    /// The commit index is persisted lazily, so the store may hold entries above
    /// the recorded commit index. An entry is applied only after it commits, hence
    /// every entry up to the highest one found in the store is committed. Missing
    /// tails are appended again and the hook receives every entry above its own
    /// durable index.
    #[allow(clippy::too_many_lines)]
    async fn restore_applied(&self) -> LogResult<()> {
        let mut st = self.state.lock().await;
        let hook_applied = match &self.hook {
            Some(hook) => hook.applied_index()?,
            None => u64::MAX,
        };

        let mut ends: HashMap<(StreamId, u32), u64> = HashMap::new();
        let mut cursors: HashMap<(StreamId, u32), u64> = st.prefix.cursors.clone();
        let mut plan = Vec::with_capacity(st.log.len());
        let mut applied_upto = st.commit_index;
        // Same rule as the live apply path: the first entry with a key stores, later ones repeat.
        let mut seen: HashMap<(StreamId, String), (u64, AppendReceipt, String)> = st
            .prefix
            .dedup
            .iter()
            .map(|(key, (receipt, digest))| (key.clone(), (st.base, *receipt, digest.clone())))
            .collect();
        for entry in &st.log {
            let RaftCommand::AppendBatch {
                stream,
                partition,
                records,
                dedup,
                ..
            } = &entry.command
            else {
                plan.push((Arc::clone(entry), 0, 0));
                continue;
            };
            if let Some(d) = dedup
                && seen.contains_key(&(stream.clone(), d.key.clone()))
            {
                plan.push((Arc::clone(entry), 0, u64::MAX));
                continue;
            }
            let key = (stream.clone(), *partition);
            let end = if let Some(end) = ends.get(&key) {
                *end
            } else {
                let end = self
                    .store
                    .partition_stats(stream, *partition)
                    .await?
                    .next_sequence;
                ends.insert(key.clone(), end);
                end
            };
            let cursor = cursors.entry(key).or_insert(1);
            let first = *cursor;
            let count = records.len() as u64;
            let present = end.saturating_sub(first).min(count);
            if present > 0 {
                applied_upto = applied_upto.max(entry.index);
            }
            if let Some(d) = dedup {
                seen.insert(
                    (stream.clone(), d.key.clone()),
                    (
                        entry.index,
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
            plan.push((Arc::clone(entry), first, present));
            *cursor += count;
        }
        st.dedup = seen
            .into_iter()
            .filter(|(_, (index, _, _))| *index <= applied_upto)
            .map(|(key, (_, receipt, digest))| (key, (receipt, digest)))
            .collect();

        let mut expected: HashMap<(StreamId, u32), u64> = HashMap::new();
        for (entry, first, present) in plan {
            if entry.index > applied_upto {
                break;
            }
            if present == u64::MAX {
                if entry.index > hook_applied
                    && let Some(hook) = &self.hook
                {
                    hook.applied(entry.index, &entry.command, None).await?;
                }
                continue;
            }
            let receipt = match &entry.command {
                RaftCommand::AppendBatch {
                    stream,
                    partition,
                    fsync,
                    records,
                    ..
                } => {
                    let key = (stream.clone(), *partition);
                    let count = records.len() as u64;
                    if present < count {
                        if ends.get(&key).copied().unwrap_or(1) != first + present {
                            return Err(err("unexpected applied offset"));
                        }
                        let skip = usize::try_from(present).map_err(err)?;
                        self.store
                            .append(
                                stream,
                                *partition,
                                *fsync,
                                records[skip..].iter().map(LogRecord::from).collect(),
                            )
                            .await?;
                        ends.insert(key.clone(), first + count);
                    }
                    expected.insert(key, first + count);
                    Some(AppendReceipt {
                        partition: *partition,
                        raft_term: 0,
                        first_sequence: first,
                        last_sequence: first + count.saturating_sub(1),
                        timestamp_ns: records.last().map_or(0, |r| r.timestamp_ns),
                    })
                }
                RaftCommand::Control { .. } => None,
            };
            if entry.index > hook_applied
                && let Some(hook) = &self.hook
            {
                hook.applied(entry.index, &entry.command, receipt.as_ref())
                    .await?;
            }
        }
        for (key, want) in expected {
            if ends.get(&key).copied().unwrap_or(1) > want {
                return Err(err("unexpected applied suffix"));
            }
        }
        st.commit_index = applied_upto;
        st.last_applied = applied_upto;
        Ok(())
    }

    fn header(&self, st: &RaftState) -> LogResult<String> {
        serde_json::to_string(&(
            self.node_id,
            &self.peers,
            st.current_term,
            st.voted_for,
            st.commit_index,
        ))
        .map_err(err)
    }

    /// Writes the header and every entry that is not yet durable, starting no later than `from`.
    ///
    /// The caller holds the state lock, which keeps journal writes in state order.
    pub(super) async fn persist(&self, st: &mut RaftState, from: Option<u64>) -> LogResult<()> {
        if self.faulted.load(Ordering::Acquire) {
            return Err(fault());
        }
        let last = st.last_log_index();
        let Some(db) = &self.journal else {
            st.durable_index = last;
            return Ok(());
        };
        let pending = (st.durable_index < last).then_some(st.durable_index + 1);
        let from = match (from, pending) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let header = self.header(st)?;
        let entries: Vec<Arc<RaftEntry>> = match from {
            Some(first) => st.log.iter().skip(st.skip_to(first)).cloned().collect(),
            None => Vec::new(),
        };
        let _order = self.journal_lock.lock().await;
        let result = blocking(|| write_journal(db, &header, from, &entries));
        if result.is_err() {
            self.faulted.store(true, Ordering::Release);
        } else {
            st.durable_index = last;
        }
        result
    }

    /// Makes the leader's log durable up to `upto` without holding the state lock
    /// during the disk write.
    ///
    /// Proposals that arrive while a write is in progress wait on the flush lock
    /// and are then written together by a single journal commit.
    pub(super) async fn flush_leader(&self, upto: u64) -> LogResult<()> {
        let Some(db) = self.journal.clone() else {
            return Ok(());
        };
        let _flush = self.flush_lock.lock().await;
        let (header, from, entries, last, epoch, order) = {
            let st = self.state.lock().await;
            if st.durable_index >= upto {
                return Ok(());
            }
            if st.last_log_index() < upto {
                return Err(Self::not_leader(&st));
            }
            if self.faulted.load(Ordering::Acquire) {
                return Err(fault());
            }
            let from = st.durable_index + 1;
            let entries: Vec<Arc<RaftEntry>> = st
                .log
                .iter()
                .skip(st.skip_to(st.durable_index + 1))
                .cloned()
                .collect();
            // Taken before the state lock is released: a later truncation waits for this write.
            let order = Arc::clone(&self.journal_lock).lock_owned().await;
            (
                self.header(&st)?,
                from,
                entries,
                st.last_log_index(),
                st.log_epoch,
                order,
            )
        };
        let result = tokio::task::spawn_blocking(move || {
            let _order = order;
            write_journal(&db, &header, Some(from), &entries)
        })
        .await
        .map_err(err)
        .and_then(|r| r);
        if result.is_err() {
            self.faulted.store(true, Ordering::Release);
            self.bump();
            return result;
        }
        let mut st = self.state.lock().await;
        if st.log_epoch == epoch {
            st.durable_index = st.durable_index.max(last);
            self.advance_commit(&mut st).await?;
        }
        self.bump();
        Ok(())
    }
}
