//! Embedded ACID metadata store backed by `redb`.
//!
//! Stores stream definitions, idempotency deduplication entries, consumer group
//! cursors, in-flight leases, and delayed message schedules.

mod audit;
pub mod batch;
pub mod held;
pub mod settle;
mod streams;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, TableHandle};

use crate::error::{LogError, LogResult};
use crate::snapshot::{StoreWriter, copy_table, only_tables, write_store};
use crate::types::{
    DelayedRecord, IdempotencyRecord, InFlightRecord, StreamConfig, StreamId, StreamMetadata,
};

const PAIR: TableDefinition<'_, &str, &str> = TableDefinition::new("storage_pair");
const STREAMS_TABLE: TableDefinition<'_, &str, &str> = TableDefinition::new("streams");
const IDEMPOTENCY_TABLE: TableDefinition<'_, &str, &str> = TableDefinition::new("idempotency");
const CURSORS_TABLE: TableDefinition<'_, &str, u64> = TableDefinition::new("cursors");
const IN_FLIGHT_TABLE: TableDefinition<'_, &str, &str> = TableDefinition::new("in_flight");
const DELAYED_TABLE: TableDefinition<'_, &str, &str> = TableDefinition::new("delayed");

const CACHE_VAR: &str = "CHASKI_META_CACHE_MIB";

/// Default limit. The operating system also caches the file, outside this process.
const CACHE_MIB: &str = "256";

/// Opener for `meta.redb`. Without a limit, `redb` caches up to 1 GiB of the file.
fn builder() -> LogResult<redb::Builder> {
    let mut builder = redb::Builder::new();
    let limit = std::env::var_os(CACHE_VAR).unwrap_or_else(|| CACHE_MIB.into());
    builder.set_cache_size(cache_bytes(&limit.to_string_lossy())?);
    Ok(builder)
}

fn cache_bytes(mib: &str) -> LogResult<usize> {
    mib.parse::<usize>()
        .ok()
        .filter(|mib| *mib > 0)
        .and_then(|mib| mib.checked_mul(1024 * 1024))
        .ok_or_else(|| LogError::Meta(format!("{CACHE_VAR} must be a whole number of MiB above 0")))
}

/// ACID embedded metadata store (`meta.redb`).
#[derive(Debug)]
pub struct MetaStore {
    db: Database,
    held: held::Receipts,
    streams: streams::Streams,
    journaled: AtomicBool,
}

impl MetaStore {
    /// Leaves the durability of consumer-group changes to a journal that replays them.
    ///
    /// Cursors, leases and acknowledgements then reach the disk with the next durable commit of
    /// this store. After a crash the caller applies again every change above a position that it
    /// commits durably here, after those changes.
    pub fn journal_groups(&self) {
        self.journaled.store(true, Ordering::Release);
    }

    /// Begins a change of a consumer group's state.
    fn begin_group(&self) -> LogResult<redb::WriteTransaction> {
        let mut tx = self.db.begin_write().map_err(meta_error)?;
        if self.journaled.load(Ordering::Acquire) {
            tx.set_durability(redb::Durability::None)
                .map_err(meta_error)?;
        }
        Ok(tx)
    }

    /// Opens or creates `meta.redb` at `path`.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`] if the database cannot be opened or initialized.
    pub fn open(path: &Path) -> LogResult<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let db = builder()?.create(path).map_err(meta_error)?;

        Self::initialize(db)
    }

    /// Create a new split-volume store, binding the file to its directory pair.
    ///
    /// # Errors
    /// Refuses to overwrite an existing database.
    pub fn create_paired(path: &Path, id: &str) -> LogResult<()> {
        std::fs::File::create_new(path)?;
        let db = Database::create(path).map_err(meta_error)?;
        Self::bind_pair(db, id)
    }

    /// Lock a stopped legacy database for a consistent offline copy.
    ///
    /// # Errors
    /// Rejects a live writer or a database that requires recovery.
    pub fn lock_source(path: &Path) -> LogResult<redb::ReadOnlyDatabase> {
        redb::ReadOnlyDatabase::open(path).map_err(meta_error)
    }

    /// Bind a verified offline copy of a legacy database to a new volume pair.
    ///
    /// # Errors
    /// Refuses invalid databases or existing volume bindings.
    pub fn bind_copy(path: &Path, id: &str) -> LogResult<()> {
        let db = Database::open(path).map_err(meta_error)?;
        db.begin_read()
            .map_err(meta_error)?
            .open_table(STREAMS_TABLE)
            .map_err(meta_error)?;
        Self::bind_pair(db, id)
    }

    fn bind_pair(db: Database, id: &str) -> LogResult<()> {
        let txn = db.begin_write().map_err(meta_error)?;
        if txn
            .open_table(PAIR)
            .map_err(meta_error)?
            .get("id")
            .map_err(meta_error)?
            .is_some()
        {
            return Err(meta_error("database already paired"));
        }
        txn.open_table(PAIR)
            .map_err(meta_error)?
            .insert("id", id)
            .map_err(meta_error)?;
        txn.commit().map_err(meta_error)?;
        Self::initialize(db)?;
        Ok(())
    }

    /// Verify the volume binding before initializing any metadata tables.
    ///
    /// # Errors
    /// Fails when the database is missing, invalid or belongs to another pair.
    pub fn open_paired(path: &Path, expected: &str) -> LogResult<Self> {
        let db = builder()?.open(path).map_err(meta_error)?;
        {
            let txn = db.begin_read().map_err(meta_error)?;
            let table = txn.open_table(PAIR).map_err(meta_error)?;
            let id = table.get("id").map_err(meta_error)?;
            if id.as_ref().is_none_or(|v| v.value() != expected) {
                return Err(LogError::Meta("wrong metadata volume".into()));
            }
        }
        Self::initialize(db)
    }

    fn initialize(db: Database) -> LogResult<Self> {
        // Ensure all tables exist.
        let write_txn = db
            .begin_write()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        {
            let mut streams = write_txn.open_table(STREAMS_TABLE).map_err(meta_error)?;
            let mut legacy = Vec::new();
            for row in streams.iter().map_err(meta_error)? {
                let (k, v) = row.map_err(meta_error)?;
                let mut meta: StreamMetadata = serde_json::from_str(v.value())?;
                if meta.stream_id.is_empty() {
                    meta.stream_id = uuid::Uuid::now_v7().to_string();
                    legacy.push((k.value().to_owned(), serde_json::to_string(&meta)?));
                }
            }
            for (key, encoded) in legacy {
                streams
                    .insert(key.as_str(), encoded.as_str())
                    .map_err(meta_error)?;
            }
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
            write_txn
                .open_table(settle::UNSETTLED)
                .map_err(meta_error)?;
            write_txn.open_table(settle::SETTLED).map_err(meta_error)?;
        }
        write_txn
            .commit()
            .map_err(|e| LogError::Meta(e.to_string()))?;

        Ok(Self {
            db,
            held: held::Receipts::default(),
            streams: streams::Streams::default(),
            journaled: AtomicBool::new(false),
        })
    }

    /// Fixes the present state of every table for a cluster snapshot.
    ///
    /// Only receipts that are in the file are included. The caller waits for the others first.
    ///
    /// # Errors
    /// Fails on a table that snapshots do not cover, and on storage errors.
    pub fn export(&self) -> LogResult<StoreWriter> {
        // Only events outside the replicated log have their receipts in memory first.
        if !self.held.is_empty() {
            return Err(LogError::Meta(
                "receipts are still waiting for the disk".to_owned(),
            ));
        }
        let tx = self.db.begin_read().map_err(meta_error)?;
        only_tables(
            &tx,
            &[
                STREAMS_TABLE.name(),
                IDEMPOTENCY_TABLE.name(),
                CURSORS_TABLE.name(),
                IN_FLIGHT_TABLE.name(),
                DELAYED_TABLE.name(),
                audit::ACKS.name(),
                settle::UNSETTLED.name(),
                settle::SETTLED.name(),
            ],
        )?;
        Ok(Box::new(move |path| {
            write_store(path, |to| {
                copy_table(&tx, to, STREAMS_TABLE)?;
                copy_table(&tx, to, IDEMPOTENCY_TABLE)?;
                copy_table(&tx, to, CURSORS_TABLE)?;
                copy_table(&tx, to, IN_FLIGHT_TABLE)?;
                copy_table(&tx, to, DELAYED_TABLE)?;
                copy_table(&tx, to, audit::ACKS)?;
                copy_table(&tx, to, settle::UNSETTLED)?;
                copy_table(&tx, to, settle::SETTLED)
            })
        }))
    }

    // --- Streams ---

    /// Stores a stream decided elsewhere (a Raft entry), keeping its original identity.
    ///
    /// Creates the stream when absent. When it exists with another `stream_id`, the replicated
    /// identity wins so that every member names the same incarnation. Partitions only grow.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`] on storage failure.
    pub fn adopt_stream(&self, adopted: &StreamMetadata) -> LogResult<()> {
        self.held.stream_changes();
        let tx = self.db.begin_write().map_err(meta_error)?;
        {
            let mut streams = tx.open_table(STREAMS_TABLE).map_err(meta_error)?;
            let key = adopted.config.id().key();
            let current: Option<StreamMetadata> =
                match streams.get(key.as_str()).map_err(meta_error)? {
                    Some(raw) => Some(serde_json::from_str(raw.value())?),
                    None => None,
                };
            let merged = match current {
                None => adopted.clone(),
                Some(mut current) => {
                    current.stream_id.clone_from(&adopted.stream_id);
                    current.config.partitions =
                        current.config.partitions.max(adopted.config.partitions);
                    current
                }
            };
            let encoded = serde_json::to_string(&merged)?;
            streams
                .insert(key.as_str(), encoded.as_str())
                .map_err(meta_error)?;
        }
        let done = tx.commit().map_err(meta_error);
        self.streams.changed(&adopted.config.id());
        done
    }

    /// Persists a new stream configuration. Fails if the stream already exists.
    ///
    /// # Errors
    /// Returns [`LogError::StreamAlreadyExists`] or [`LogError::Meta`].
    pub fn create_stream(
        &self,
        config: StreamConfig,
        created_at_ns: i64,
    ) -> LogResult<StreamMetadata> {
        self.insert_stream(StreamMetadata {
            stream_id: uuid::Uuid::now_v7().to_string(),
            config,
            created_at_ns,
            fork: None,
        })
    }

    /// Persists a new stream, which may be a fork.
    ///
    /// # Errors
    /// Returns [`LogError::StreamAlreadyExists`] or [`LogError::Meta`].
    pub fn insert_stream(&self, meta: StreamMetadata) -> LogResult<StreamMetadata> {
        let config = &meta.config;
        let key = config.id().key();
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
                    namespace: config.namespace.clone(),
                    name: config.name.clone(),
                });
            }
            table
                .insert(key.as_str(), encoded.as_str())
                .map_err(|e| LogError::Meta(e.to_string()))?;
        }
        settle::track(&write_txn, &config.id(), 0..config.partitions)?;
        if let Some(fork) = &meta.fork {
            // The receipts of inherited events are those of the source.
            let mut settled = write_txn.open_table(settle::SETTLED).map_err(meta_error)?;
            for (partition, end) in &fork.ends {
                settled
                    .insert(
                        settle::partition_key(&config.id(), *partition).as_str(),
                        *end,
                    )
                    .map_err(meta_error)?;
            }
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
        let changes = match self.streams.get(id) {
            Ok(stream) => return Ok(Some(stream)),
            Err(changes) => changes,
        };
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
            Some(guard) => {
                let stream = serde_json::from_str(guard.value())?;
                self.streams.keep(id, &stream, changes);
                Ok(Some(stream))
            }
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
        self.held.stream_changes();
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
        if existed {
            let prefix = format!("{key}/");
            for definition in [IDEMPOTENCY_TABLE, IN_FLIGHT_TABLE, settle::UNSETTLED] {
                write_txn
                    .open_table(definition)
                    .map_err(meta_error)?
                    .retain(|k, _| !k.starts_with(&prefix))
                    .map_err(meta_error)?;
            }
            for definition in [CURSORS_TABLE, settle::SETTLED] {
                write_txn
                    .open_table(definition)
                    .map_err(meta_error)?
                    .retain(|k, _| !k.starts_with(&prefix))
                    .map_err(meta_error)?;
            }
            // Schedules are sorted by time, including legacy keys.
            write_txn
                .open_table(DELAYED_TABLE)
                .map_err(meta_error)?
                .retain(|_, v| {
                    !serde_json::from_str::<DelayedRecord>(v)
                        .is_ok_and(|r| r.namespace == id.namespace && r.stream == id.name)
                })
                .map_err(meta_error)?;
        }
        let done = write_txn.commit();
        self.streams.changed(id);
        done.map_err(|e| LogError::Meta(e.to_string()))?;
        if existed {
            self.held.forget(&format!("{key}/"));
        }
        Ok(existed)
    }

    /// Increase the partition count without overwriting concurrent metadata updates.
    ///
    /// # Errors
    /// Returns storage or encoding errors.
    pub fn expand(&self, id: &StreamId, partitions: u32) -> LogResult<bool> {
        let tx = self.db.begin_write().map_err(meta_error)?;
        {
            let mut streams = tx.open_table(STREAMS_TABLE).map_err(meta_error)?;
            let key = id.key();
            let mut stream: StreamMetadata = {
                let Some(raw) = streams.get(key.as_str()).map_err(meta_error)? else {
                    return Ok(false);
                };
                serde_json::from_str(raw.value())?
            };
            if partitions <= stream.config.partitions {
                return Ok(false);
            }
            settle::track(&tx, id, stream.config.partitions..partitions)?;
            stream.config.partitions = partitions;
            streams
                .insert(key.as_str(), serde_json::to_string(&stream)?.as_str())
                .map_err(meta_error)?;
        }
        let done = tx.commit().map_err(meta_error);
        self.streams.changed(id);
        done?;
        Ok(true)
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
        let found = self.get_receipts(stream, std::iter::once(message_id))?;
        Ok(found.into_iter().next().flatten())
    }

    /// Looks up several messages of `stream`, in order.
    ///
    /// # Errors
    /// Returns [`LogError::Meta`] or [`LogError::Serialization`].
    pub fn get_receipts<'a>(
        &self,
        stream: &StreamId,
        message_ids: impl Iterator<Item = &'a str>,
    ) -> LogResult<Vec<Option<IdempotencyRecord>>> {
        let prefix = stream.key();
        let keys: Vec<_> = message_ids.map(|id| format!("{prefix}/{id}")).collect();
        // Memory first: a receipt leaves it only after the database has it.
        let held = self.held.get(keys.iter().map(String::as_str));
        let current = if held.iter().any(Option::is_some) {
            self.get_stream(stream)?.map(|meta| meta.stream_id)
        } else {
            None
        };
        let read_txn = self.db.begin_read().map_err(meta_error)?;
        let table = read_txn.open_table(IDEMPOTENCY_TABLE).map_err(meta_error)?;
        keys.iter()
            .zip(held)
            .map(|(key, held)| {
                if let Some(held) = held.filter(|h| Some(h.stream_id()) == current.as_deref()) {
                    return Ok(Some(held.receipt()));
                }
                match table.get(key.as_str()).map_err(meta_error)? {
                    Some(stored) => Ok(Some(serde_json::from_str(stored.value())?)),
                    None => Ok(None),
                }
            })
            .collect()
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
        let write_txn = self.begin_group()?;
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
        let rows = table.range(prefix.as_str()..);
        for entry in rows.map_err(|e| LogError::Meta(e.to_string()))? {
            let (k, v) = entry.map_err(|e| LogError::Meta(e.to_string()))?;
            let Some(rest) = k.value().strip_prefix(&prefix) else {
                break;
            };
            if let Some((group, part_str)) = rest.rsplit_once('/')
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
        let write_txn = self.begin_group()?;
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
        let rows = table.range(prefix.as_str()..);
        for entry in rows.map_err(|e| LogError::Meta(e.to_string()))? {
            let (k, v) = entry.map_err(|e| LogError::Meta(e.to_string()))?;
            let Some(delivery_id) = k.value().strip_prefix(&prefix) else {
                break;
            };
            // With more parts, the row belongs to a group whose name begins with this one.
            if !delivery_id.contains('/') {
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
        self.schedule(record, None)
    }

    /// Persist the schedule and its optional producer receipt together.
    ///
    /// # Errors
    /// Returns database and encoding errors.
    pub fn schedule(
        &self,
        record: &DelayedRecord,
        receipt: Option<&IdempotencyRecord>,
    ) -> LogResult<()> {
        let key = format!(
            "{:020}/{}",
            record.deliver_at_ns.max(0),
            serde_json::to_string(&(&record.namespace, &record.stream, &record.id))?
        );
        let encoded = serde_json::to_string(record)?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| LogError::Meta(e.to_string()))?;
        {
            if let Some(receipt) = receipt {
                let key = format!("{}/{}/{}", record.namespace, record.stream, record.id);
                write_txn
                    .open_table(IDEMPOTENCY_TABLE)
                    .map_err(meta_error)?
                    .insert(key.as_str(), serde_json::to_string(receipt)?.as_str())
                    .map_err(meta_error)?;
            }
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

    /// Read up to `limit` due schedules, except those that `skip` names by key, without removing
    /// them. Includes legacy keys.
    ///
    /// # Errors
    /// Returns storage or decoding errors.
    pub fn due_delayed(
        &self,
        now_ns: i64,
        limit: usize,
        skip: impl Fn(&str) -> bool,
    ) -> LogResult<Vec<(String, DelayedRecord)>> {
        let tx = self.db.begin_read().map_err(meta_error)?;
        let table = tx.open_table(DELAYED_TABLE).map_err(meta_error)?;
        let mut due = Vec::new();
        for entry in table.iter().map_err(meta_error)? {
            let (key, value) = entry.map_err(meta_error)?;
            if skip(key.value()) {
                continue;
            }
            if due.len() == limit {
                break;
            }
            let record: DelayedRecord = serde_json::from_str(value.value())?;
            if record.deliver_at_ns > now_ns {
                break;
            }
            due.push((key.value().to_owned(), record));
        }
        Ok(due)
    }

    /// Complete a schedule only after its durable receipt exists.
    ///
    /// # Errors
    /// Returns database errors.
    pub fn finish_delayed(&self, key: &str) -> LogResult<()> {
        let tx = self.db.begin_write().map_err(meta_error)?;
        tx.open_table(DELAYED_TABLE)
            .map_err(meta_error)?
            .remove(key)
            .map_err(meta_error)?;
        tx.commit().map_err(meta_error)
    }

    /// Atomically advance dispatch and persist its lease, or skip an expired record.
    ///
    /// # Errors
    /// Returns database or encoding errors.
    pub fn dispatch(
        &self,
        stream: &StreamId,
        group: &str,
        partition: u32,
        expected: Option<u64>,
        next: u64,
        lease: Option<&InFlightRecord>,
    ) -> LogResult<bool> {
        let tx = self.begin_group()?;
        {
            let mut cursors = tx.open_table(CURSORS_TABLE).map_err(meta_error)?;
            let key = cursor_key(stream, group, partition);
            if cursors
                .get(key.as_str())
                .map_err(meta_error)?
                .map(|v| v.value())
                != expected
            {
                return Ok(false);
            }
            cursors.insert(key.as_str(), next).map_err(meta_error)?;
            if let Some(item) = lease {
                tx.open_table(IN_FLIGHT_TABLE)
                    .map_err(meta_error)?
                    .insert(
                        in_flight_key(stream, group, &item.delivery_id).as_str(),
                        serde_json::to_string(item)?.as_str(),
                    )
                    .map_err(meta_error)?;
            }
        }
        tx.commit().map_err(meta_error)?;
        Ok(true)
    }

    /// Replace a lease only if no concurrent acknowledgement or retry won.
    ///
    /// # Errors
    /// Returns database or encoding errors.
    pub fn renew(
        &self,
        stream: &StreamId,
        group: &str,
        old: &InFlightRecord,
        new: &InFlightRecord,
    ) -> LogResult<bool> {
        let tx = self.begin_group()?;
        {
            let mut table = tx.open_table(IN_FLIGHT_TABLE).map_err(meta_error)?;
            let key = in_flight_key(stream, group, &old.delivery_id);
            let encoded = serde_json::to_string(old)?;
            if table
                .get(key.as_str())
                .map_err(meta_error)?
                .is_none_or(|v| v.value() != encoded)
            {
                return Ok(false);
            }
            table.remove(key.as_str()).map_err(meta_error)?;
            table
                .insert(
                    in_flight_key(stream, group, &new.delivery_id).as_str(),
                    serde_json::to_string(new)?.as_str(),
                )
                .map_err(meta_error)?;
        }
        tx.commit().map_err(meta_error)?;
        Ok(true)
    }
}

fn meta_error(e: impl std::fmt::Display) -> LogError {
    LogError::Meta(e.to_string())
}

fn cursor_key(stream: &StreamId, group: &str, partition: u32) -> String {
    format!("{}/{group}/{partition}", stream.key())
}

fn in_flight_key(stream: &StreamId, group: &str, delivery_id: &str) -> String {
    format!("{}/{group}/{delivery_id}", stream.key())
}

#[cfg(test)]
mod cache_tests {
    use super::cache_bytes;

    #[test]
    fn a_cache_limit_is_a_positive_number_of_mib() {
        assert_eq!(cache_bytes("64").ok(), Some(64 * 1024 * 1024));
        for bad in ["", "0", "-1", "64MiB", "1.5", "99999999999999999999"] {
            assert!(cache_bytes(bad).is_err(), "{bad:?} was accepted");
        }
        assert!(cache_bytes(&usize::MAX.to_string()).is_err());
    }
}
