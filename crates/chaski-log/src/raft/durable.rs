use super::{
    LogError, LogRecord, LogResult, LogStore, RaftCommand, RaftEntry, RaftNode, RaftState,
};
use redb::{ReadableTable, TableDefinition};
use std::{collections::HashMap, path::Path, sync::atomic::Ordering};

pub(super) const TABLE: TableDefinition<'_, u64, &str> = TableDefinition::new("consensus_v1");
pub(super) fn err(e: impl std::fmt::Display) -> LogError {
    LogError::Raft(e.to_string())
}

impl RaftNode {
    /// Attach durable consensus state before exposing this node to peers.
    ///
    /// # Errors
    /// Rejects a different membership, missing journal or conflicting applied data.
    pub async fn recover(mut self, root: &Path) -> LogResult<Self> {
        let path = root.join("consensus.redb");
        let populated = root
            .join("streams")
            .read_dir()?
            .next()
            .transpose()?
            .is_some();
        let db = redb::Database::create(path).map_err(err)?;
        let tx = db.begin_write().map_err(err)?;
        {
            let snapshot = super::snapshot::restore(&tx)?;
            let t = tx.open_table(TABLE).map_err(err)?;
            let st = self.state.get_mut();
            if let Some(header) = t.get(0).map_err(err)? {
                let (id, peers, term, vote, commit): (u64, Vec<u64>, u64, Option<u64>, u64) =
                    serde_json::from_str(header.value()).map_err(err)?;
                if id != self.node_id || peers != self.peers {
                    return Err(err("consensus membership mismatch"));
                }
                st.current_term = term;
                self.current_term_atomic.store(term, Ordering::Relaxed);
                st.voted_for = vote;
                st.commit_index = commit;
                if snapshot.len() as u64 > commit || snapshot.iter().any(|e| e.term > term) {
                    return Err(err("snapshot exceeds durable progress"));
                }
                st.log = snapshot;
                for row in t.range(1..).map_err(err)? {
                    let (key, value) = row.map_err(err)?;
                    let entry: RaftEntry = serde_json::from_str(value.value()).map_err(err)?;
                    if key.value() != st.last_log_index() + 1
                        || entry.index != key.value()
                        || entry.term > term
                    {
                        return Err(err("invalid consensus log"));
                    }
                    st.log.push(entry);
                }
                if commit > st.last_log_index() {
                    return Err(err("invalid commit index"));
                }
            } else if populated || !snapshot.is_empty() {
                return Err(err("missing consensus journal"));
            }
        }
        tx.commit().map_err(err)?;
        self.journal = Some(db);
        self.persist(&*self.state.lock().await, None)?;
        self.verify_prefix().await?;
        Ok(self)
    }
    async fn verify_prefix(&mut self) -> LogResult<()> {
        let st = self.state.get_mut();
        let mut cursors = HashMap::new();
        for entry in Self::collect_unapplied(st) {
            let RaftCommand::AppendBatch {
                stream,
                partition,
                fsync,
                records,
            } = entry.command;
            let cursor = cursors.entry((stream.clone(), partition)).or_insert(1_u64);
            let existing = self
                .store
                .read(&stream, partition, *cursor, records.len(), usize::MAX)
                .await?;
            for (i, (r, want)) in existing.iter().zip(&records).enumerate() {
                if r.sequence != *cursor + i as u64
                    || r.key.as_ref() != want.key
                    || r.payload.as_ref() != want.payload
                    || r.headers.as_ref() != want.headers
                    || r.timestamp_ns != want.timestamp_ns
                    || r.ttl_ms != want.ttl_ms
                    || r.deliver_at_ns != want.deliver_at_ns
                {
                    return Err(err("applied prefix mismatch"));
                }
            }
            if existing.len() < records.len() {
                if self
                    .store
                    .partition_stats(&stream, partition)
                    .await?
                    .next_sequence
                    != *cursor + existing.len() as u64
                {
                    return Err(err("unexpected applied offset"));
                }
                self.store
                    .append(
                        &stream,
                        partition,
                        fsync,
                        records[existing.len()..]
                            .iter()
                            .map(LogRecord::from)
                            .collect(),
                    )
                    .await?;
            }
            *cursor += records.len() as u64;
            st.last_applied = entry.index;
        }
        for ((stream, partition), next) in cursors {
            if self
                .store
                .partition_stats(&stream, partition)
                .await?
                .next_sequence
                != next
            {
                return Err(err("unexpected applied suffix"));
            }
        }
        Ok(())
    }

    pub(super) fn persist(&self, st: &RaftState, from: Option<u64>) -> LogResult<()> {
        if self.faulted.load(Ordering::Acquire) {
            return Err(err("consensus storage fault"));
        }
        let Some(db) = &self.journal else {
            return Ok(());
        };
        let result = (|| {
            let header = serde_json::to_string(&(
                self.node_id,
                &self.peers,
                st.current_term,
                st.voted_for,
                st.commit_index,
            ))
            .map_err(err)?;
            let tx = db.begin_write().map_err(err)?;
            {
                let mut t = tx.open_table(TABLE).map_err(err)?;
                t.insert(0, header.as_str()).map_err(err)?;
                if let Some(first) = from {
                    loop {
                        let last = t.last().map_err(err)?.map_or(0, |(k, _)| k.value());
                        if last < first {
                            break;
                        }
                        t.remove(last).map_err(err)?;
                    }
                    for entry in st.log.iter().skip(usize::try_from(first - 1).map_err(err)?) {
                        t.insert(
                            entry.index,
                            serde_json::to_string(entry).map_err(err)?.as_str(),
                        )
                        .map_err(err)?;
                    }
                }
            }
            tx.commit().map_err(err)
        })();
        if result.is_err() {
            self.faulted.store(true, Ordering::Release);
        }
        result
    }
}
