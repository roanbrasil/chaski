//! Embedded ACID metadata store backed by `redb`.
//!
//! Stores stream definitions, idempotency deduplication entries, consumer group
//! cursors, in-flight leases, and delayed message schedules.

use std::collections::BTreeMap;
use std::path::Path;

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};

use crate::error::{LogError, LogResult};
use crate::types::{
    DelayedRecord, IdempotencyRecord, InFlightRecord, StreamConfig, StreamId, StreamMetadata,
};

const STREAMS_TABLE: TableDefinition<'_, &str, &str> = TableDefinition::new("streams");
const IDEMPOTENCY_TABLE: TableDefinition<'_, &str, &str> = TableDefinition::new("idempotency");
const CURSORS_TABLE: TableDefinition<'_, &str, u64> = TableDefinition::new("cursors");
const IN_FLIGHT_TABLE: TableDefinition<'_, &str, &str> = TableDefinition::new("in_flight");
const DELAYED_TABLE: TableDefinition<'_, &str, &str> = TableDefinition::new("delayed");

/// ACID embedded metadata store (`meta.redb`).
#[derive(Debug)]
pub struct MetaStore {
    db: Database,
}

impl MetaStore {
    /// Opens or creates `meta.redb` at `path`.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`] if the database cannot be opened or initialized.
    pub fn open(path: &Path) -> LogResult<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let db = Database::create(path).map_err(|e| LogError::Meta(e.to_string()))?;

        // Ensure all tables exist.
        let write_txn = db
            .begin_write()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        {
            let _ = write_txn
                .open_table(STREAMS_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
            let _ = write_txn
                .open_table(IDEMPOTENCY_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
            let _ = write_txn
                .open_table(CURSORS_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
            let _ = write_txn
                .open_table(IN_FLIGHT_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
            let _ = write_txn
                .open_table(DELAYED_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| LogError::Meta(e.to_string()))?;

        Ok(Self { db })
    }

    // --- Streams ---

    /// Persists a new stream configuration. Fails if the stream already exists.
    ///
    /// # Errors
    /// Returns [`LogError::StreamAlreadyExists`] or [`LogError::Meta`].
    pub fn create_stream(
        &self,
        config: StreamConfig,
        created_at_ns: i64,
    ) -> LogResult<StreamMetadata> {
        let key = config.id().key();
        let meta = StreamMetadata {
            config: config.clone(),
            created_at_ns,
        };
        let encoded = serde_json::to_string(&meta)?;

        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(STREAMS_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
            if table
                .get(key.as_str())
                .map_err(|e| LogError::Meta(e.to_string()))?
                .is_some()
            {
                return Err(LogError::StreamAlreadyExists {
                    namespace: config.namespace,
                    name: config.name,
                });
            }
            table
                .insert(key.as_str(), encoded.as_str())
                .map_err(|e| LogError::Meta(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        Ok(meta)
    }

    /// Looks up stream metadata by [`StreamId`].
    ///
    /// # Errors
    /// Returns [`LogError::Meta`] or [`LogError::Serialization`].
    pub fn get_stream(&self, id: &StreamId) -> LogResult<Option<StreamMetadata>> {
        let key = id.key();
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        let table = read_txn
            .open_table(STREAMS_TABLE)
            .map_err(|e| LogError::Meta(e.to_string()))?;
        let val = table
            .get(key.as_str())
            .map_err(|e| LogError::Meta(e.to_string()))?;
        match val {
            Some(guard) => Ok(Some(serde_json::from_str(guard.value())?)),
            None => Ok(None),
        }
    }

    /// Lists all streams, optionally filtered by `namespace` (empty = all namespaces).
    ///
    /// # Errors
    /// Returns [`LogError::Meta`] or [`LogError::Serialization`].
    pub fn list_streams(&self, namespace: &str) -> LogResult<Vec<StreamMetadata>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        let table = read_txn
            .open_table(STREAMS_TABLE)
            .map_err(|e| LogError::Meta(e.to_string()))?;

        let mut results = Vec::new();
        for entry in table.iter().map_err(|e| LogError::Meta(e.to_string()))? {
            let (_, val) = entry.map_err(|e| LogError::Meta(e.to_string()))?;
            let meta: StreamMetadata = serde_json::from_str(val.value())?;
            if namespace.is_empty() || meta.config.namespace == namespace {
                results.push(meta);
            }
        }
        Ok(results)
    }

    /// Deletes a stream's metadata record. Returns `true` if it existed.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`].
    pub fn delete_stream(&self, id: &StreamId) -> LogResult<bool> {
        let key = id.key();
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        let existed = {
            let mut table = write_txn
                .open_table(STREAMS_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
            table
                .remove(key.as_str())
                .map_err(|e| LogError::Meta(e.to_string()))?
                .is_some()
        };
        write_txn
            .commit()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        Ok(existed)
    }

    // --- Idempotency ---

    /// Checks whether `message_id` was already published to `stream`.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`] or [`LogError::Serialization`].
    pub fn get_idempotency(
        &self,
        stream: &StreamId,
        message_id: &str,
    ) -> LogResult<Option<IdempotencyRecord>> {
        let key = format!("{}/{message_id}", stream.key());
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        let table = read_txn
            .open_table(IDEMPOTENCY_TABLE)
            .map_err(|e| LogError::Meta(e.to_string()))?;
        let val = table
            .get(key.as_str())
            .map_err(|e| LogError::Meta(e.to_string()))?;
        match val {
            Some(guard) => Ok(Some(serde_json::from_str(guard.value())?)),
            None => Ok(None),
        }
    }

    /// Records a committed `(stream, message_id)` for idempotent publish deduplication.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`] or [`LogError::Serialization`].
    pub fn put_idempotency(
        &self,
        stream: &StreamId,
        message_id: &str,
        record: &IdempotencyRecord,
    ) -> LogResult<()> {
        let key = format!("{}/{message_id}", stream.key());
        let encoded = serde_json::to_string(record)?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(IDEMPOTENCY_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
            table
                .insert(key.as_str(), encoded.as_str())
                .map_err(|e| LogError::Meta(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        Ok(())
    }

    // --- Consumer Group Cursors ---

    /// Gets the committed cursor (last dispatched/committed sequence) for a consumer group partition.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`].
    pub fn get_cursor(
        &self,
        stream: &StreamId,
        group: &str,
        partition: u32,
    ) -> LogResult<Option<u64>> {
        let key = cursor_key(stream, group, partition);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        let table = read_txn
            .open_table(CURSORS_TABLE)
            .map_err(|e| LogError::Meta(e.to_string()))?;
        let val = table
            .get(key.as_str())
            .map_err(|e| LogError::Meta(e.to_string()))?;
        Ok(val.map(|g| g.value()))
    }

    /// Persists the cursor sequence for a consumer group partition.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`].
    pub fn set_cursor(
        &self,
        stream: &StreamId,
        group: &str,
        partition: u32,
        sequence: u64,
    ) -> LogResult<()> {
        let key = cursor_key(stream, group, partition);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(CURSORS_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
            table
                .insert(key.as_str(), sequence)
                .map_err(|e| LogError::Meta(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        Ok(())
    }

    /// Lists all consumer groups and their committed partition offsets for `stream`.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`].
    pub fn list_consumer_group_cursors(
        &self,
        stream: &StreamId,
    ) -> LogResult<BTreeMap<String, BTreeMap<u32, u64>>> {
        let prefix = format!("{}/", stream.key());
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        let table = read_txn
            .open_table(CURSORS_TABLE)
            .map_err(|e| LogError::Meta(e.to_string()))?;

        let mut groups: BTreeMap<String, BTreeMap<u32, u64>> = BTreeMap::new();
        for entry in table.iter().map_err(|e| LogError::Meta(e.to_string()))? {
            let (k, v) = entry.map_err(|e| LogError::Meta(e.to_string()))?;
            let key_str = k.value();
            if let Some(rest) = key_str.strip_prefix(&prefix)
                && let Some((group, part_str)) = rest.rsplit_once('/')
                && let Ok(partition) = part_str.parse::<u32>()
            {
                groups
                    .entry(group.to_owned())
                    .or_default()
                    .insert(partition, v.value());
            }
        }
        Ok(groups)
    }

    // --- In-Flight Deliveries ---

    /// Inserts or updates an in-flight delivery record.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`] or [`LogError::Serialization`].
    pub fn put_in_flight(
        &self,
        stream: &StreamId,
        group: &str,
        record: &InFlightRecord,
    ) -> LogResult<()> {
        let key = in_flight_key(stream, group, &record.delivery_id);
        let encoded = serde_json::to_string(record)?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(IN_FLIGHT_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
            table
                .insert(key.as_str(), encoded.as_str())
                .map_err(|e| LogError::Meta(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        Ok(())
    }

    /// Removes and returns an in-flight delivery record by `delivery_id`.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`] or [`LogError::Serialization`].
    pub fn remove_in_flight(
        &self,
        stream: &StreamId,
        group: &str,
        delivery_id: &str,
    ) -> LogResult<Option<InFlightRecord>> {
        let key = in_flight_key(stream, group, delivery_id);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        let removed = {
            let mut table = write_txn
                .open_table(IN_FLIGHT_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
            table
                .remove(key.as_str())
                .map_err(|e| LogError::Meta(e.to_string()))?
                .map(|g| g.value().to_owned())
        };
        write_txn
            .commit()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        match removed {
            Some(s) => Ok(Some(serde_json::from_str(&s)?)),
            None => Ok(None),
        }
    }

    /// Lists all in-flight deliveries for `(stream, group)`.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`] or [`LogError::Serialization`].
    pub fn list_in_flight(&self, stream: &StreamId, group: &str) -> LogResult<Vec<InFlightRecord>> {
        let prefix = format!("{}/{group}/", stream.key());
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        let table = read_txn
            .open_table(IN_FLIGHT_TABLE)
            .map_err(|e| LogError::Meta(e.to_string()))?;

        let mut results = Vec::new();
        for entry in table.iter().map_err(|e| LogError::Meta(e.to_string()))? {
            let (k, v) = entry.map_err(|e| LogError::Meta(e.to_string()))?;
            if k.value().starts_with(&prefix) {
                results.push(serde_json::from_str(v.value())?);
            }
        }
        Ok(results)
    }

    // --- Delayed Messages ---

    /// Schedules a delayed message for future delivery.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`] or [`LogError::Serialization`].
    pub fn put_delayed(&self, record: &DelayedRecord) -> LogResult<()> {
        let key = format!("{:020}/{}", record.deliver_at_ns.max(0), record.id);
        let encoded = serde_json::to_string(record)?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(DELAYED_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
            table
                .insert(key.as_str(), encoded.as_str())
                .map_err(|e| LogError::Meta(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        Ok(())
    }

    /// Atomically pops all delayed messages with `deliver_at_ns <= now_ns` up to `limit`.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`] or [`LogError::Serialization`].
    pub fn pop_due_delayed(&self, now_ns: i64, limit: usize) -> LogResult<Vec<DelayedRecord>> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        let mut due_keys = Vec::new();
        let mut due_records = Vec::new();
        {
            let table = write_txn
                .open_table(DELAYED_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
            for entry in table.iter().map_err(|e| LogError::Meta(e.to_string()))? {
                if due_records.len() >= limit {
                    break;
                }
                let (k, v) = entry.map_err(|e| LogError::Meta(e.to_string()))?;
                let rec: DelayedRecord = serde_json::from_str(v.value())?;
                if rec.deliver_at_ns <= now_ns {
                    due_keys.push(k.value().to_owned());
                    due_records.push(rec);
                } else {
                    break;
                }
            }
        }

        if !due_keys.is_empty() {
            let mut table = write_txn
                .open_table(DELAYED_TABLE)
                .map_err(|e| LogError::Meta(e.to_string()))?;
            for key in &due_keys {
                let _ = table
                    .remove(key.as_str())
                    .map_err(|e| LogError::Meta(e.to_string()))?;
            }
        }

        write_txn
            .commit()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        Ok(due_records)
    }
}

fn cursor_key(stream: &StreamId, group: &str, partition: u32) -> String {
    format!("{}/{group}/{partition}", stream.key())
}

fn in_flight_key(stream: &StreamId, group: &str, delivery_id: &str) -> String {
    format!("{}/{group}/{delivery_id}", stream.key())
}
