//! State machine for openraft: committed entries go to [`EmbeddedLogStore`] and the hook.
// openraft declares its storage traits with async functions.
#![allow(clippy::unused_async_trait_impl)]

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use futures::{Stream, StreamExt};
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine, Snapshot};
use openraft::type_config::alias::{SnapshotMetaOf, SnapshotOf, StoredMembershipOf};

use super::journal::{DedupTable, Journal, Loaded, err, log_id_at};
use super::types::{Applied, LogId, Membership, TypeConfig, log_id};
use super::{ApplyHook, RaftCommand, RaftEntry};
use crate::embedded::EmbeddedLogStore;
use crate::error::LogResult;
use crate::store::LogStore;
use crate::types::{AppendReceipt, FsyncPolicy, LogRecord, StreamId};

/// What the node reads from the state machine without going through openraft.
#[derive(Debug, Default)]
pub(super) struct Progress {
    pub(super) index: AtomicU64,
    pub(super) term: AtomicU64,
    /// Applying failed, or the node is being dropped. Nothing is applied from then on.
    pub(super) stopped: AtomicBool,
    /// Leaderships that the node has seen since it started.
    pub(super) leaders: AtomicU64,
}

impl Progress {
    fn set(&self, at: LogId) {
        self.term.store(at.leader_id.term, Ordering::Release);
        self.index.store(at.index, Ordering::Release);
    }
}

#[derive(Debug)]
pub(super) struct Machine {
    pub(super) store: Arc<EmbeddedLogStore>,
    pub(super) hook: Option<Arc<dyn ApplyHook>>,
    pub(super) journal: Arc<Journal>,
    membership: Membership,
    pub(super) applied: LogId,
    /// Receipt and digest of the first stored append per `(stream, key)`.
    pub(super) dedup: DedupTable,
    pub(super) progress: Arc<Progress>,
}

impl Machine {
    pub(super) fn new(
        store: Arc<EmbeddedLogStore>,
        journal: Arc<Journal>,
        membership: Membership,
        hook: Option<Arc<dyn ApplyHook>>,
        progress: Arc<Progress>,
    ) -> Self {
        Self {
            store,
            hook,
            journal,
            membership,
            applied: log_id(0, 0),
            dedup: DedupTable::new(),
            progress,
        }
    }

    fn stored_membership(&self) -> StoredMembershipOf<TypeConfig> {
        StoredMembershipOf::<TypeConfig>::new(Some(log_id(0, 0)), self.membership.clone())
    }

    /// Applies one committed entry.
    async fn apply_one(&mut self, entry: &RaftEntry) -> LogResult<Option<Applied>> {
        if entry.is_internal() {
            return Ok(None);
        }
        let outcome = match entry.command.as_ref() {
            RaftCommand::AppendBatch {
                stream,
                partition,
                fsync,
                records,
                dedup,
                first,
                ..
            } => {
                let known = dedup.as_ref().and_then(|d| {
                    self.dedup
                        .get(&(stream.clone(), d.key.clone()))
                        .map(|(receipt, digest)| (*receipt, digest.clone(), d))
                });
                if let Some((earlier, digest, d)) = known {
                    if digest == d.digest {
                        Applied::Repeated(earlier)
                    } else {
                        Applied::Conflict {
                            expected: digest,
                            actual: d.digest.clone(),
                        }
                    }
                } else if let Some(moved) = self.moved(stream, *partition, *first).await? {
                    moved
                } else {
                    let batch = records.iter().map(LogRecord::from).collect();
                    let receipt = self
                        .store
                        .append(stream, *partition, self.apply_policy(*fsync), batch)
                        .await?;
                    if let Some(d) = dedup {
                        self.dedup
                            .insert((stream.clone(), d.key.clone()), (receipt, d.digest.clone()));
                    }
                    Applied::Stored(receipt)
                }
            }
            RaftCommand::Control { .. } => {
                if let Some(hook) = &self.hook {
                    hook.applied(entry.index, &entry.command, None).await?;
                }
                return Ok(None);
            }
        };
        if let Some(hook) = &self.hook {
            let stored = match &outcome {
                Applied::Stored(receipt) => Some(receipt),
                _ => None,
            };
            hook.applied(entry.index, &entry.command, stored).await?;
        }
        Ok(Some(outcome))
    }

    /// Whether the partition continues elsewhere than at `first`, the sequence an entry asked for.
    async fn moved(
        &self,
        stream: &StreamId,
        partition: u32,
        first: Option<u64>,
    ) -> LogResult<Option<Applied>> {
        let Some(expected) = first else {
            return Ok(None);
        };
        let next = self
            .store
            .partition_stats(stream, partition)
            .await?
            .next_sequence;
        Ok((next != expected).then_some(Applied::Moved { expected, next }))
    }

    /// With a journal the committed entry is already durable on a majority, so the
    /// segment write does not need its own synchronous flush. Recovery completes a
    /// segment that lost its tail.
    fn apply_policy(&self, requested: FsyncPolicy) -> FsyncPolicy {
        match (self.journal.is_durable(), requested) {
            (true, FsyncPolicy::Always) => FsyncPolicy::Interval { interval_ms: 10 },
            (_, other) => other,
        }
    }

    /// Reconciles the applied data with the journal after a restart.
    ///
    /// The commit index is persisted lazily, so the store may hold entries above
    /// the recorded commit index. An entry is applied only after it commits, hence
    /// every entry up to the highest one found in the store is committed. Missing
    /// tails are appended again and the hook receives every entry above its own
    /// durable index.
    #[allow(clippy::too_many_lines)]
    pub(super) async fn restore(&mut self, loaded: Loaded) -> LogResult<()> {
        let Loaded {
            entries, prefix, ..
        } = loaded;
        let purged = self.journal.purged();
        let base = self.journal.base();
        let hook_applied = match &self.hook {
            Some(hook) => hook.applied_index()?,
            None => u64::MAX,
        };

        let mut ends: HashMap<(StreamId, u32), u64> = HashMap::new();
        let mut cursors: HashMap<(StreamId, u32), u64> = prefix.cursors;
        let mut plan = Vec::with_capacity(entries.len());
        let mut applied_upto = self.journal.committed().map_or(base, |c| c.index.max(base));
        // Same rule as the live apply path: the first entry with a key stores, later ones repeat.
        let mut seen: HashMap<(StreamId, String), (u64, AppendReceipt, String)> = prefix
            .dedup
            .into_iter()
            .map(|(key, (receipt, digest))| (key, (base, receipt, digest)))
            .collect();
        for entry in &entries {
            let RaftCommand::AppendBatch {
                stream,
                partition,
                records,
                dedup,
                first: wanted,
                ..
            } = entry.command.as_ref()
            else {
                plan.push((entry, 0, 0));
                continue;
            };
            if let Some(d) = dedup
                && seen.contains_key(&(stream.clone(), d.key.clone()))
            {
                plan.push((entry, 0, u64::MAX));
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
            if wanted.is_some_and(|wanted| wanted != first) {
                plan.push((entry, 0, u64::MAX));
                continue;
            }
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
                        rebuilt_receipt(*partition, first, records),
                        d.digest.clone(),
                    ),
                );
            }
            plan.push((entry, first, present));
            *cursor += count;
        }
        self.dedup = seen
            .into_iter()
            .filter(|(_, (index, _, _))| *index <= applied_upto)
            .map(|(key, (_, receipt, digest))| (key, (receipt, digest)))
            .collect();

        let mut expected: HashMap<(StreamId, u32), u64> = HashMap::new();
        for (entry, first, present) in plan {
            if entry.index > applied_upto {
                break;
            }
            let receipt = match entry.command.as_ref() {
                RaftCommand::AppendBatch {
                    stream,
                    partition,
                    fsync,
                    records,
                    ..
                } if present != u64::MAX => {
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
                    Some(rebuilt_receipt(*partition, first, records))
                }
                _ => None,
            };
            if entry.index > hook_applied
                && !entry.is_internal()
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
        self.applied = log_id_at(&entries, purged, applied_upto);
        self.progress.set(self.applied);
        Ok(())
    }
}

fn rebuilt_receipt(
    partition: u32,
    first: u64,
    records: &[super::ReplicatedRecord],
) -> AppendReceipt {
    AppendReceipt {
        partition,
        raft_term: 0,
        first_sequence: first,
        last_sequence: first + (records.len() as u64).saturating_sub(1),
        timestamp_ns: records.last().map_or(0, |r| r.timestamp_ns),
    }
}

/// Marks a position in the log. It carries no data.
///
/// openraft purges only entries that a snapshot covers. The state behind a real snapshot spans
/// the segments, the metadata store and every store fed by the [`ApplyHook`], which this node
/// cannot export. So the marker exists on this node alone, to let
/// [`super::RaftNode::compact_through`] purge what every member already holds, and the network
/// refuses to send it.
#[derive(Debug)]
pub(super) struct Marker(SnapshotMetaOf<TypeConfig>);

impl RaftSnapshotBuilder<TypeConfig> for Marker {
    type SnapshotData = ();

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<TypeConfig, ()>> {
        Ok(Snapshot {
            meta: self.0.clone(),
            snapshot: (),
        })
    }
}

impl RaftStateMachine<TypeConfig> for Machine {
    type SnapshotData = ();
    type SnapshotBuilder = Marker;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogId>, StoredMembershipOf<TypeConfig>)> {
        Ok((Some(self.applied), self.stored_membership()))
    }

    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<TypeConfig>>> + Unpin + Send,
    {
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            // A majority without this node may have committed the entry. It reaches the segments
            // only after this node's journal holds it, so the segments never run ahead of the
            // journal that recovery reads.
            if self.progress.stopped.load(Ordering::Acquire)
                || !self.journal.wait_durable(entry.index).await
            {
                return Err(io::Error::other("consensus storage fault"));
            }
            match self.apply_one(&entry).await {
                Ok(outcome) => {
                    self.applied = openraft::entry::RaftEntry::log_id(&entry);
                    self.progress.set(self.applied);
                    if let Some(responder) = responder {
                        responder.send(outcome);
                    }
                }
                Err(e) => {
                    // Partly applied. openraft stops this node on the error; a restart completes
                    // the append and replays the hook.
                    self.progress.stopped.store(true, Ordering::Release);
                    tracing::error!(index = entry.index, error = %e, "cannot apply a committed entry");
                    return Err(io::Error::other(e.to_string()));
                }
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Marker {
        Marker(SnapshotMetaOf::<TypeConfig> {
            last_log_id: Some(self.applied),
            last_membership: self.stored_membership(),
        })
    }

    async fn install_snapshot(
        &mut self,
        _meta: &SnapshotMetaOf<TypeConfig>,
        _snapshot: (),
    ) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "snapshot transfer is not supported",
        ))
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<TypeConfig, ()>>> {
        // Entries are purged only up to a marker, so the purge point stands for the newest one.
        Ok(self.journal.purged().map(|purged| Snapshot {
            meta: SnapshotMetaOf::<TypeConfig> {
                last_log_id: Some(purged),
                last_membership: self.stored_membership(),
            },
            snapshot: (),
        }))
    }
}
