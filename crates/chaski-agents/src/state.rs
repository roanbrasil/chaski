//! Shared state for agent memory & blackboard patterns:
//! - [`KvStore`]: Versioned key-value store with optimistic CAS (`redb`).
//! - [`ObjectStore`]: Content-addressed SHA-256 blob store on disk.

use std::collections::VecDeque;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use bytes::Bytes;
use chaski_core::{Broker, BrokerError, ControlHandler, normalize_namespace, now_ns, sha256_hex};
use chaski_log::snapshot::{StoreWriter, copy_table, only_tables, write_store};
use chaski_log::{LogError, LogResult};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, TableHandle};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{AgentError, AgentResult};

type Table = TableDefinition<'static, &'static str, &'static str>;
const KV_TABLE: Table = TableDefinition::new("agent_kv");
/// Entries of a cluster. Entries that a node stored on its own before it joined stay apart,
/// because the other members do not have them.
const CLUSTER_KV_TABLE: Table = TableDefinition::new("agent_kv_cluster");

/// Versioned entry stored in [`KvStore`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvEntry {
    /// Tenant namespace.
    pub namespace: String,
    /// Key name.
    pub key: String,
    /// Monotonic version number (starts at `1`).
    pub version: u64,
    /// Stored JSON value.
    pub value: serde_json::Value,
    /// Last update timestamp in nanoseconds.
    pub updated_at_ns: i64,
}

/// Persistent versioned key-value store supporting optimistic CAS.
pub struct KvStore {
    db: Database,
    table: Table,
}

impl std::fmt::Debug for KvStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KvStore").finish_non_exhaustive()
    }
}

impl KvStore {
    /// Opens or creates `state.redb` at `path`.
    ///
    /// # Errors
    /// Returns [`AgentError::Store`] or [`AgentError::Io`].
    pub fn open(path: &Path) -> AgentResult<Self> {
        Self::open_table(path, KV_TABLE)
    }

    /// Opens the entries that a cluster replicates, for [`ReplicatedKv`].
    ///
    /// # Errors
    /// Same as [`Self::open`].
    pub fn open_replicated(path: &Path) -> AgentResult<Self> {
        let old = Self::open(path)?.list_all()?.len();
        if old > 0 {
            tracing::warn!(
                count = old,
                "KV entries saved before the store was replicated are not used"
            );
        }
        Self::open_table(path, CLUSTER_KV_TABLE)
    }

    fn open_table(path: &Path, table: Table) -> AgentResult<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let db = Database::create(path).map_err(|e| AgentError::Store(e.to_string()))?;
        let write_txn = db
            .begin_write()
            .map_err(|e| AgentError::Store(e.to_string()))?;
        {
            let _ = write_txn
                .open_table(table)
                .map_err(|e| AgentError::Store(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| AgentError::Store(e.to_string()))?;
        Ok(Self { db, table })
    }

    /// Reads a key from `namespace`.
    ///
    /// # Errors
    /// Returns [`AgentError::Store`] or [`AgentError::Serialization`].
    pub fn get(&self, namespace: &str, key: &str) -> AgentResult<Option<KvEntry>> {
        let full = kv_key(&normalize_namespace(namespace), key);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| AgentError::Store(e.to_string()))?;
        let table = read_txn
            .open_table(self.table)
            .map_err(|e| AgentError::Store(e.to_string()))?;
        match table
            .get(full.as_str())
            .map_err(|e| AgentError::Store(e.to_string()))?
        {
            Some(g) => Ok(Some(serde_json::from_str(g.value())?)),
            None => Ok(None),
        }
    }

    /// Writes `value` to `(namespace, key)`.
    ///
    /// When `expected_version` is `Some(v)`, enforces compare-and-swap (use `Some(0)` to
    /// require that the key does not yet exist).
    ///
    /// # Errors
    /// Returns [`AgentError::CasConflict`] if `expected_version` does not match.
    pub fn put(
        &self,
        namespace: &str,
        key: &str,
        value: serde_json::Value,
        expected_version: Option<u64>,
    ) -> AgentResult<KvEntry> {
        let ns = normalize_namespace(namespace);
        let full = kv_key(&ns, key);

        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| AgentError::Store(e.to_string()))?;
        let entry = {
            let mut table = write_txn
                .open_table(self.table)
                .map_err(|e| AgentError::Store(e.to_string()))?;
            let current_version = match table
                .get(full.as_str())
                .map_err(|e| AgentError::Store(e.to_string()))?
            {
                Some(g) => serde_json::from_str::<KvEntry>(g.value())?.version,
                None => 0,
            };

            if let Some(expected) = expected_version
                && current_version != expected
            {
                return Err(AgentError::CasConflict {
                    key: key.to_owned(),
                    expected,
                    actual: current_version,
                });
            }

            let entry = KvEntry {
                namespace: ns,
                key: key.to_owned(),
                version: current_version.saturating_add(1),
                value,
                updated_at_ns: now_ns(),
            };
            let encoded = serde_json::to_string(&entry)?;
            table
                .insert(full.as_str(), encoded.as_str())
                .map_err(|e| AgentError::Store(e.to_string()))?;
            entry
        };
        write_txn
            .commit()
            .map_err(|e| AgentError::Store(e.to_string()))?;
        Ok(entry)
    }

    /// Deletes a key from `namespace`. Returns `true` if it existed.
    ///
    /// # Errors
    /// Returns [`AgentError::Store`].
    pub fn delete(&self, namespace: &str, key: &str) -> AgentResult<bool> {
        let full = kv_key(&normalize_namespace(namespace), key);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| AgentError::Store(e.to_string()))?;
        let existed = {
            let mut table = write_txn
                .open_table(self.table)
                .map_err(|e| AgentError::Store(e.to_string()))?;
            table
                .remove(full.as_str())
                .map_err(|e| AgentError::Store(e.to_string()))?
                .is_some()
        };
        write_txn
            .commit()
            .map_err(|e| AgentError::Store(e.to_string()))?;
        Ok(existed)
    }

    /// Lists all entries in `namespace` whose key starts with `prefix`.
    ///
    /// # Errors
    /// Returns [`AgentError::Store`] or [`AgentError::Serialization`].
    pub fn list_prefix(&self, namespace: &str, prefix: &str) -> AgentResult<Vec<KvEntry>> {
        let ns = normalize_namespace(namespace);
        self.scan(&format!("{ns}/{prefix}"))
    }

    fn list_all(&self) -> AgentResult<Vec<KvEntry>> {
        self.scan("")
    }

    /// Stores what the leader decided, if `base` is still the version of the key. A version that
    /// moved on means that this change was applied before, or that another one came first.
    fn apply(&self, change: &KvChange) -> AgentResult<bool> {
        let full = kv_key(&change.namespace, &change.key);
        let store = |e: redb::Error| AgentError::Store(e.to_string());
        let write_txn = self.db.begin_write().map_err(|e| store(e.into()))?;
        {
            let mut table = write_txn
                .open_table(self.table)
                .map_err(|e| store(e.into()))?;
            let version = match table.get(full.as_str()).map_err(|e| store(e.into()))? {
                Some(g) => serde_json::from_str::<KvEntry>(g.value())?.version,
                None => 0,
            };
            if version != change.base {
                return Ok(false);
            }
            if let Some(entry) = &change.entry {
                let encoded = serde_json::to_string(entry)?;
                table
                    .insert(full.as_str(), encoded.as_str())
                    .map_err(|e| store(e.into()))?;
            } else {
                table.remove(full.as_str()).map_err(|e| store(e.into()))?;
            }
        }
        write_txn.commit().map_err(|e| store(e.into()))?;
        Ok(true)
    }

    fn scan(&self, full_prefix: &str) -> AgentResult<Vec<KvEntry>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| AgentError::Store(e.to_string()))?;
        let table = read_txn
            .open_table(self.table)
            .map_err(|e| AgentError::Store(e.to_string()))?;

        let mut out = Vec::new();
        for item in table.iter().map_err(|e| AgentError::Store(e.to_string()))? {
            let (k, v) = item.map_err(|e| AgentError::Store(e.to_string()))?;
            if k.value().starts_with(full_prefix) {
                out.push(serde_json::from_str(v.value())?);
            }
        }
        Ok(out)
    }
}

fn kv_key(ns: &str, key: &str) -> String {
    format!("{ns}/{key}")
}

/// Kind of the Raft entries that change the key-value store.
pub const KV_KIND: &str = "agents.kv";
/// Identifiers of applied changes kept so that a proposer finds its own.
const KEEP_APPLIED: usize = 1024;

/// One replicated change of a key.
#[derive(Debug, Serialize, Deserialize)]
struct KvChange {
    id: String,
    namespace: String,
    key: String,
    /// Version of the key that this change replaces. `0` if it does not exist.
    base: u64,
    /// The new entry, or `None` to delete the key.
    entry: Option<KvEntry>,
}

/// A [`KvStore`] whose changes are Raft entries in a cluster. Without a cluster it writes to the
/// store directly.
///
/// The leader decides the new version of a key and every member stores the same entry. Reads use
/// the local copy, so a member that lags behind can return an older version. A compare-and-swap
/// is always decided on the current one.
pub struct ReplicatedKv {
    store: KvStore,
    broker: OnceLock<Weak<Broker>>,
    clustered: bool,
    /// One change at a time for each key. Different keys share a slot only by chance.
    changing: [tokio::sync::Mutex<()>; 64],
    applied: Mutex<VecDeque<String>>,
}

impl std::fmt::Debug for ReplicatedKv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicatedKv")
            .field("clustered", &self.clustered)
            .finish_non_exhaustive()
    }
}

impl ReplicatedKv {
    /// Wraps the store of a standalone broker.
    #[must_use]
    pub fn standalone(store: KvStore) -> Self {
        Self::new(store, false)
    }

    /// Wraps a store from [`KvStore::open_replicated`]. Give the result to the broker as the
    /// handler of [`KV_KIND`] before the node recovers, then call [`Self::attach`].
    #[must_use]
    pub fn clustered(store: KvStore) -> Self {
        Self::new(store, true)
    }

    fn new(store: KvStore, clustered: bool) -> Self {
        Self {
            store,
            broker: OnceLock::new(),
            clustered,
            changing: std::array::from_fn(|_| tokio::sync::Mutex::new(())),
            applied: Mutex::default(),
        }
    }

    /// Sends later changes through `broker`.
    pub fn attach(&self, broker: &Arc<Broker>) {
        let _ = self.broker.set(Arc::downgrade(broker));
    }

    fn applied(&self) -> std::sync::MutexGuard<'_, VecDeque<String>> {
        self.applied.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Reads a key from the local copy.
    ///
    /// # Errors
    /// Same as [`KvStore::get`].
    pub fn get(&self, namespace: &str, key: &str) -> AgentResult<Option<KvEntry>> {
        self.store.get(namespace, key)
    }

    /// Writes a key. See [`KvStore::put`] for `expected_version`.
    ///
    /// # Errors
    /// Same as [`KvStore::put`], and [`AgentError::Broker`] on a member that is not the leader or
    /// has no majority.
    pub async fn put(
        &self,
        namespace: &str,
        key: &str,
        value: serde_json::Value,
        expected_version: Option<u64>,
    ) -> AgentResult<KvEntry> {
        if !self.clustered {
            return self.store.put(namespace, key, value, expected_version);
        }
        let namespace = normalize_namespace(namespace);
        self.change(&namespace, key, |base| {
            if let Some(expected) = expected_version
                && base != expected
            {
                return Err(AgentError::CasConflict {
                    key: key.to_owned(),
                    expected,
                    actual: base,
                });
            }
            let entry = KvEntry {
                namespace: namespace.clone(),
                key: key.to_owned(),
                version: base.saturating_add(1),
                value,
                updated_at_ns: now_ns(),
            };
            Ok(Some((Some(entry.clone()), entry)))
        })
        .await?
        .ok_or_else(|| AgentError::Store("the entry was not written".to_owned()))
    }

    /// Deletes a key. Returns `true` if it existed.
    ///
    /// # Errors
    /// Same as [`KvStore::delete`], and [`AgentError::Broker`] as in [`Self::put`].
    pub async fn delete(&self, namespace: &str, key: &str) -> AgentResult<bool> {
        if !self.clustered {
            return self.store.delete(namespace, key);
        }
        let namespace = normalize_namespace(namespace);
        let deleted = self
            .change(&namespace, key, |base| Ok((base > 0).then_some((None, ()))))
            .await?;
        Ok(deleted.is_some())
    }

    /// Decides a change on the current version of the key and replicates it.
    async fn change<R: Send>(
        &self,
        namespace: &str,
        key: &str,
        decide: impl FnOnce(u64) -> AgentResult<Option<(Option<KvEntry>, R)>> + Send,
    ) -> AgentResult<Option<R>> {
        let broker = self.broker.get().and_then(Weak::upgrade).ok_or_else(|| {
            BrokerError::ControlPlane("the broker is starting or shutting down".to_owned())
        })?;
        let full = kv_key(namespace, key);
        let slot = usize::from(Sha256::digest(full.as_bytes())[0]) % self.changing.len();
        let _changing = self.changing[slot].lock().await;
        // Read what earlier leaders acknowledged before deciding.
        broker.ready_leader().await?;
        let base = self.store.get(namespace, key)?.map_or(0, |e| e.version);
        let Some((entry, out)) = decide(base)? else {
            return Ok(None);
        };
        let change = KvChange {
            id: uuid::Uuid::now_v7().to_string(),
            namespace: namespace.to_owned(),
            key: key.to_owned(),
            base,
            entry,
        };
        let body = serde_json::to_string(&change)?;
        broker.replicate_control(KV_KIND, body).await?;
        if self.applied().contains(&change.id) {
            Ok(Some(out))
        } else {
            Err(BrokerError::ControlPlane(
                "another change of the key was applied first, try again".to_owned(),
            )
            .into())
        }
    }
}

#[async_trait::async_trait]
impl ControlHandler for ReplicatedKv {
    async fn apply(&self, kind: &str, body: &str) -> LogResult<()> {
        if kind != KV_KIND {
            return Err(LogError::Raft(format!("unknown key-value entry '{kind}'")));
        }
        let change: KvChange = serde_json::from_str(body)?;
        let stored = self
            .store
            .apply(&change)
            .map_err(|e| LogError::Meta(e.to_string()))?;
        if stored {
            let mut applied = self.applied();
            applied.push_back(change.id);
            if applied.len() > KEEP_APPLIED {
                applied.pop_front();
            }
        }
        Ok(())
    }

    fn export(&self) -> LogResult<StoreWriter> {
        let failed = |e: redb::TransactionError| LogError::Meta(e.to_string());
        let tx = self.store.db.begin_read().map_err(failed)?;
        only_tables(&tx, &[KV_TABLE.name(), CLUSTER_KV_TABLE.name()])?;
        // Entries that this node kept for itself stay out.
        Ok(Box::new(move |path| {
            write_store(path, |to| copy_table(&tx, to, CLUSTER_KV_TABLE))
        }))
    }
}

/// Content-addressed SHA-256 object store for large agent artifacts & blackboard blobs.
#[derive(Debug, Clone)]
pub struct ObjectStore {
    root: PathBuf,
}

impl ObjectStore {
    /// Opens or creates an [`ObjectStore`] under `<data_dir>/objects/`.
    ///
    /// # Errors
    /// Returns [`AgentError::Io`] if the directory cannot be created.
    pub fn open(data_dir: impl AsRef<Path>) -> AgentResult<Self> {
        let root = data_dir.as_ref().join("objects");
        std::fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    /// Stores `data` content-addressed by its SHA-256 hex digest and returns the digest. The
    /// object is on disk when this returns. A stored object that is damaged is replaced.
    ///
    /// # Errors
    /// Returns [`AgentError::Io`] on write failure.
    pub fn put(&self, data: &[u8]) -> AgentResult<String> {
        let hash = sha256_hex(data);
        let path = self.object_path(&hash)?;
        let level = &self.root.join(&hash[..2]);
        let dir = &level.join(&hash[2..4]);
        fs::create_dir_all(dir)?;
        if fs::read(&path).is_ok_and(|stored| stored == data) {
            File::open(&path)?.sync_all()?;
        } else {
            // The final name must never show a part of the object.
            let mut file = tempfile::Builder::new().make_in(dir, |path| File::create_new(path))?;
            file.write_all(data)?;
            file.as_file().sync_all()?;
            file.persist(&path).map_err(|err| err.error)?;
        }
        #[cfg(unix)]
        for dir in [dir, level, &self.root] {
            File::open(dir)?.sync_all()?;
        }
        Ok(hash)
    }

    /// Reads an object by its SHA-256 hex `hash`.
    ///
    /// # Errors
    /// Returns [`AgentError::ObjectNotFound`] if missing, or [`AgentError::Io`].
    pub fn get(&self, hash: &str) -> AgentResult<Bytes> {
        let path = self.object_path(hash)?;
        if !path.exists() {
            return Err(AgentError::ObjectNotFound(hash.to_owned()));
        }
        let bytes = std::fs::read(&path)?;
        if sha256_hex(&bytes) != hash {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "object digest mismatch",
            )
            .into());
        }
        Ok(Bytes::from(bytes))
    }

    /// Deletes an object by `hash`. Returns `true` if it existed.
    ///
    /// # Errors
    /// Returns [`AgentError::Io`].
    pub fn delete(&self, hash: &str) -> AgentResult<bool> {
        let path = self.object_path(hash)?;
        if path.exists() {
            std::fs::remove_file(&path)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn object_path(&self, hash: &str) -> AgentResult<PathBuf> {
        if hash.len() != 64
            || !hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(AgentError::InvalidArgument(
                "expected a lowercase SHA-256 digest".into(),
            ));
        }
        Ok(self.root.join(&hash[..2]).join(&hash[2..4]).join(hash))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[tokio::test]
    async fn a_change_delivered_twice_or_decided_too_early_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let old = KvStore::open(&path).unwrap();
        old.put("default", "k", 1.into(), None).unwrap();
        drop(old);
        let kv = ReplicatedKv::clustered(KvStore::open_replicated(&path).unwrap());
        // What this node stored on its own is unknown to the other members.
        assert!(kv.get("default", "k").unwrap().is_none());

        let change = |base: u64, value: Option<u64>| {
            let entry = value.map(|value| KvEntry {
                namespace: "default".into(),
                key: "k".into(),
                version: base + 1,
                value: value.into(),
                updated_at_ns: 1,
            });
            serde_json::to_string(&KvChange {
                id: format!("{base}-{value:?}"),
                namespace: "default".into(),
                key: "k".into(),
                base,
                entry,
            })
            .unwrap()
        };
        for body in [change(0, Some(5)), change(1, Some(6)), change(1, Some(9))] {
            kv.apply(KV_KIND, &body).await.unwrap();
            kv.apply(KV_KIND, &body).await.unwrap();
        }
        let entry = kv.get("default", "k").unwrap().unwrap();
        assert_eq!((entry.version, entry.value), (2, 6.into()));
        kv.apply(KV_KIND, &change(2, None)).await.unwrap();
        assert!(kv.get("default", "k").unwrap().is_none());
    }
}
