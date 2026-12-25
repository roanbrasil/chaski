//! Receipts written ahead of the disk, for streams that sync in the background.
//!
//! Such a receipt is committed without a sync and noted in `UNSETTLED` in the same transaction.
//! Once the event behind it is synced, the note goes away and `SETTLED` moves forward. After a
//! crash, notes point to receipts whose event may be gone, and `SETTLED` says from where the log
//! may hold events whose receipt is gone.
use redb::{ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};
use std::collections::{BTreeMap, BTreeSet};

use super::{
    CURSORS_TABLE, IDEMPOTENCY_TABLE, IN_FLIGHT_TABLE, MetaStore, STREAMS_TABLE, meta_error,
};
use crate::{IdempotencyRecord, InFlightRecord, LogResult, StreamId};

pub(super) const UNSETTLED: TableDefinition<'_, &str, &str> = TableDefinition::new("unsettled_v1");
pub(super) const SETTLED: TableDefinition<'_, &str, u64> = TableDefinition::new("settled_v2");

/// A receipt whose event is stored but maybe not synced.
#[derive(Debug, Clone)]
pub struct Unsettled {
    /// Stream incarnation that owns this note. Never persisted in the note key.
    pub stream_id: String,
    /// Partition of the event, as [`partition_key`] writes it.
    pub partition: String,
    /// Sequence of the event.
    pub sequence: u64,
}

impl Unsettled {
    pub(super) fn row(&self) -> String {
        format!("{}/{:020}", self.partition, self.sequence)
    }
}

/// Names one partition in the settlement tables.
#[must_use]
pub fn partition_key(stream: &StreamId, partition: u32) -> String {
    format!("{}/{partition}", stream.key())
}

/// What recovery found in the log.
#[derive(Debug, Default)]
pub struct Recovery {
    /// Receipts to add where none exists.
    pub receipts: Vec<(StreamId, String, IdempotencyRecord)>,
    /// Last sequence of each partition that was checked.
    pub ends: BTreeMap<String, u64>,
}

/// Settled sequences that wait for an earlier one, per partition. Publications finish out of
/// order, so a batch often misses a sequence that the next one brings.
pub(super) type Ahead = BTreeMap<String, (String, BTreeSet<u64>)>;

/// Read each stream identity once per transaction, including when old and
/// new receipts for the same partition happen to share a batch.
#[derive(Default)]
pub(super) struct Generations(BTreeMap<String, String>);

#[derive(serde::Deserialize)]
struct Identity {
    stream_id: String,
}

impl Generations {
    pub(super) fn matches(&mut self, tx: &WriteTransaction, item: &Unsettled) -> LogResult<bool> {
        let Some((name, _)) = item.partition.rsplit_once('/') else {
            return Ok(false);
        };
        if let Some(id) = self.0.get(name) {
            return Ok(id == &item.stream_id);
        }
        let streams = tx.open_table(STREAMS_TABLE).map_err(meta_error)?;
        let Some(raw) = streams.get(name).map_err(meta_error)? else {
            return Ok(false);
        };
        let id = serde_json::from_str::<Identity>(raw.value())?.stream_id;
        let matches = id == item.stream_id;
        self.0.insert(name.to_owned(), id);
        Ok(matches)
    }
}

/// More than this in one partition means that the missing receipt will not come. A restart then
/// reads the log from there.
const MAX_AHEAD: usize = 1_000_000;

pub(super) fn settle(
    tx: &WriteTransaction,
    items: &[Unsettled],
    ahead: &mut Ahead,
) -> LogResult<()> {
    let mut rows = tx.open_table(UNSETTLED).map_err(meta_error)?;
    let mut generations = Generations::default();
    let mut known = Vec::with_capacity(items.len());
    for item in items {
        // Check before removing a row. A replacement can reuse the same sequence.
        if !generations.matches(tx, item)? {
            continue;
        }
        if rows
            .remove(item.row().as_str())
            .map_err(meta_error)?
            .is_some()
        {
            known.push(item);
        }
    }
    advance(tx, known, ahead)
}

/// Moves `SETTLED` forward over events that are synced and have their receipt.
pub(super) fn advance<'a>(
    tx: &WriteTransaction,
    items: impl IntoIterator<Item = &'a Unsettled>,
    ahead: &mut Ahead,
) -> LogResult<()> {
    let mut touched = BTreeSet::new();
    for item in items {
        touched.insert(item.partition.as_str());
        let (generation, sequences) = ahead.entry(item.partition.clone()).or_default();
        if *generation != item.stream_id {
            generation.clone_from(&item.stream_id);
            sequences.clear();
        }
        sequences.insert(item.sequence);
    }
    let mut settled = tx.open_table(SETTLED).map_err(meta_error)?;
    for partition in touched {
        let Some((_, sequences)) = ahead.get_mut(partition) else {
            continue;
        };
        let mut end = settled
            .get(partition)
            .map_err(meta_error)?
            .map_or(0, |v| v.value());
        while let Some(sequence) = sequences
            .first()
            .copied()
            .filter(|s| *s <= end.saturating_add(1))
        {
            sequences.pop_first();
            end = end.max(sequence);
        }
        if sequences.is_empty() || sequences.len() > MAX_AHEAD {
            ahead.remove(partition);
        }
        settled.insert(partition, end).map_err(meta_error)?;
    }
    Ok(())
}

/// Marks new partitions, so recovery checks them from their first event.
pub(super) fn track(
    tx: &WriteTransaction,
    stream: &StreamId,
    partitions: std::ops::Range<u32>,
) -> LogResult<()> {
    let mut settled = tx.open_table(SETTLED).map_err(meta_error)?;
    for partition in partitions {
        settled
            .insert(partition_key(stream, partition).as_str(), 0)
            .map_err(meta_error)?;
    }
    Ok(())
}

/// Moves groups back that had read events the log lost. They would skip the events that take
/// those sequences next.
/// Returns whether any group changed.
fn rewind_groups(tx: &WriteTransaction, ends: &BTreeMap<String, u64>) -> LogResult<bool> {
    let mut changed = false;
    let mut leases = tx.open_table(IN_FLIGHT_TABLE).map_err(meta_error)?;
    let mut cursors = tx.open_table(CURSORS_TABLE).map_err(meta_error)?;
    let streams = tx.open_table(STREAMS_TABLE).map_err(meta_error)?;
    for row in streams.iter().map_err(meta_error)? {
        let (stream, _) = row.map_err(meta_error)?;
        let prefix = format!("{}/", stream.value());
        let end_of = |partition: &str| ends.get(&format!("{prefix}{partition}")).copied();
        let mut ahead = Vec::new();
        for row in cursors.range(prefix.as_str()..).map_err(meta_error)? {
            let (key, cursor) = row.map_err(meta_error)?;
            let Some(rest) = key.value().strip_prefix(&prefix) else {
                break;
            };
            if let Some((_, partition)) = rest.rsplit_once('/')
                && let Some(end) = end_of(partition)
                && cursor.value() > end
            {
                ahead.push((key.value().to_owned(), end));
            }
        }
        changed |= !ahead.is_empty();
        for (key, end) in ahead {
            cursors.insert(key.as_str(), end).map_err(meta_error)?;
        }
        let mut lost = Vec::new();
        for row in leases.range(prefix.as_str()..).map_err(meta_error)? {
            let (key, lease) = row.map_err(meta_error)?;
            if !key.value().starts_with(&prefix) {
                break;
            }
            let lease: InFlightRecord = serde_json::from_str(lease.value())?;
            if end_of(&lease.partition.to_string()).is_some_and(|end| lease.sequence > end) {
                lost.push(key.value().to_owned());
            }
        }
        changed |= !lost.is_empty();
        for key in lost {
            leases.remove(key.as_str()).map_err(meta_error)?;
        }
    }
    Ok(changed)
}

impl MetaStore {
    /// Last settled sequence of a partition, if it ever had a receipt written ahead.
    ///
    /// # Errors
    /// Returns storage errors.
    pub fn settled(&self, partition: &str) -> LogResult<Option<u64>> {
        let tx = self.db.begin_read().map_err(meta_error)?;
        let table = tx.open_table(SETTLED).map_err(meta_error)?;
        let value = table.get(partition).map_err(meta_error)?;
        Ok(value.map(|v| v.value()))
    }

    /// Partitions with receipts written ahead of the disk when the last process stopped.
    ///
    /// # Errors
    /// Returns storage errors.
    pub fn unsettled_partitions(&self) -> LogResult<Vec<String>> {
        let tx = self.db.begin_read().map_err(meta_error)?;
        let table = tx.open_table(UNSETTLED).map_err(meta_error)?;
        let mut found: Vec<String> = Vec::new();
        for row in table.iter().map_err(meta_error)? {
            let (key, _) = row.map_err(meta_error)?;
            if let Some((partition, _)) = key.value().rsplit_once('/')
                && found.last().is_none_or(|last| last != partition)
            {
                found.push(partition.to_owned());
            }
        }
        Ok(found)
    }

    /// Drops receipts of events the log lost, adds the missing ones and settles what was checked,
    /// in one durable transaction. Groups that read lost events are moved back. Partitions that
    /// are not in `ends` keep their notes.
    ///
    /// # Errors
    /// Returns storage or decoding errors. Nothing changes then.
    pub fn recover_receipts(&self, found: &Recovery) -> LogResult<()> {
        let mut changed = !found.receipts.is_empty();
        let tx = self.db.begin_write().map_err(meta_error)?;
        {
            let mut receipts = tx.open_table(IDEMPOTENCY_TABLE).map_err(meta_error)?;
            let mut notes = tx.open_table(UNSETTLED).map_err(meta_error)?;
            for row in notes.iter().map_err(meta_error)? {
                changed = true;
                let (row, receipt) = row.map_err(meta_error)?;
                let Some((partition, sequence)) = row
                    .value()
                    .rsplit_once('/')
                    .and_then(|(p, s)| Some((p, s.parse::<u64>().ok()?)))
                else {
                    continue;
                };
                let lost = found.ends.get(partition).is_some_and(|end| sequence > *end);
                let stale = lost
                    && receipts
                        .get(receipt.value())
                        .map_err(meta_error)?
                        .map(|raw| serde_json::from_str::<IdempotencyRecord>(raw.value()))
                        .transpose()?
                        .is_some_and(|r| {
                            r.sequence == sequence
                                && partition.ends_with(&format!("/{}", r.partition))
                        });
                if stale {
                    receipts.remove(receipt.value()).map_err(meta_error)?;
                }
            }
            notes
                .retain(|row, _| {
                    row.rsplit_once('/')
                        .is_some_and(|(partition, _)| !found.ends.contains_key(partition))
                })
                .map_err(meta_error)?;

            let streams = tx.open_table(STREAMS_TABLE).map_err(meta_error)?;
            for (stream, id, receipt) in &found.receipts {
                let key = format!("{}/{id}", stream.key());
                let known = receipts.get(key.as_str()).map_err(meta_error)?.is_some();
                let exists = streams
                    .get(stream.key().as_str())
                    .map_err(meta_error)?
                    .is_some();
                if !known && exists {
                    receipts
                        .insert(key.as_str(), serde_json::to_string(receipt)?.as_str())
                        .map_err(meta_error)?;
                }
            }
            let mut settled = tx.open_table(SETTLED).map_err(meta_error)?;
            for (partition, end) in &found.ends {
                let before = settled
                    .insert(partition.as_str(), *end)
                    .map_err(meta_error)?;
                changed |= before.is_none_or(|v| v.value() != *end);
            }
        }
        changed |= rewind_groups(&tx, &found.ends)?;
        if changed {
            tx.commit().map_err(meta_error)
        } else {
            // Usual after a clean stop. Publishing need not wait for the disk.
            tx.abort().map_err(meta_error)
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::StreamConfig;

    #[test]
    fn gaps_and_late_batches_never_advance_or_regress_the_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let store = MetaStore::open(&dir.path().join("meta.redb")).unwrap();
        let stream = store
            .create_stream(StreamConfig::new("default", "orders"), 0)
            .unwrap();
        let key = "default/orders/0";
        let mut ahead = Ahead::new();
        let mut commit = |seqs: &[u64]| {
            let tx = store.db.begin_write().unwrap();
            let items: Vec<_> = seqs
                .iter()
                .map(|&sequence| Unsettled {
                    stream_id: stream.stream_id.clone(),
                    partition: key.into(),
                    sequence,
                })
                .collect();
            {
                let mut notes = tx.open_table(UNSETTLED).unwrap();
                for item in &items {
                    notes.insert(item.row().as_str(), "test").unwrap();
                }
            }
            settle(&tx, &items, &mut ahead).unwrap();
            tx.commit().unwrap();
            store.settled(key).unwrap()
        };
        assert_eq!(commit(&[1000, 2, 1]), Some(2));
        assert_eq!(commit(&[1]), Some(2));
        assert_eq!(commit(&[5, 4]), Some(2));
        assert_eq!(commit(&[3]), Some(5));
        let found = Recovery {
            ends: BTreeMap::from([(key.into(), 1)]),
            ..Recovery::default()
        };
        store.recover_receipts(&found).unwrap();
        assert_eq!(store.settled(key).unwrap(), Some(1));
    }

    #[test]
    fn groups_ahead_of_the_log_move_back() {
        let dir = tempfile::tempdir().unwrap();
        let store = MetaStore::open(&dir.path().join("meta.redb")).unwrap();
        let mut config = StreamConfig::new("default", "orders");
        config.partitions = 2;
        let id = config.id();
        store.create_stream(config, 0).unwrap();
        assert_eq!(store.settled(&partition_key(&id, 1)).unwrap(), Some(0));
        store.set_cursor(&id, "ahead", 0, 9).unwrap();
        store.set_cursor(&id, "behind", 0, 3).unwrap();
        store.set_cursor(&id, "unchecked", 1, 9).unwrap();
        let found = Recovery {
            ends: BTreeMap::from([(partition_key(&id, 0), 5)]),
            ..Recovery::default()
        };
        store.recover_receipts(&found).unwrap();
        assert_eq!(store.get_cursor(&id, "ahead", 0).unwrap(), Some(5));
        assert_eq!(store.get_cursor(&id, "behind", 0).unwrap(), Some(3));
        assert_eq!(store.get_cursor(&id, "unchecked", 1).unwrap(), Some(9));
        assert_eq!(store.settled(&partition_key(&id, 0)).unwrap(), Some(5));
    }
}
