//! Shared state for agent memory & blackboard patterns:
//! - [`KvStore`]: Versioned key-value store with optimistic CAS (`redb`).
//! - [`ObjectStore`]: Content-addressed SHA-256 blob store on disk.

use std::path::{Path, PathBuf};

use bytes::Bytes;
use chaski_core::{normalize_namespace, now_ns};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{AgentError, AgentResult};

const KV_TABLE: TableDefinition<'_, &str, &str> = TableDefinition::new("agent_kv");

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
#[derive(Debug)]
pub struct KvStore {
    db: Database,
}

impl KvStore {
    /// Opens or creates `state.redb` at `path`.
    ///
    /// # Errors
    /// Returns [`AgentError::Store`] or [`AgentError::Io`].
    pub fn open(path: &Path) -> AgentResult<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let db = Database::create(path).map_err(|e| AgentError::Store(e.to_string()))?;
        let write_txn = db
            .begin_write()
            .map_err(|e| AgentError::Store(e.to_string()))?;
        {
            let _ = write_txn
                .open_table(KV_TABLE)
                .map_err(|e| AgentError::Store(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| AgentError::Store(e.to_string()))?;
        Ok(Self { db })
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
            .open_table(KV_TABLE)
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
                .open_table(KV_TABLE)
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
                .open_table(KV_TABLE)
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
        let full_prefix = format!("{ns}/{prefix}");
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| AgentError::Store(e.to_string()))?;
        let table = read_txn
            .open_table(KV_TABLE)
            .map_err(|e| AgentError::Store(e.to_string()))?;

        let mut out = Vec::new();
        for item in table.iter().map_err(|e| AgentError::Store(e.to_string()))? {
            let (k, v) = item.map_err(|e| AgentError::Store(e.to_string()))?;
            if k.value().starts_with(&full_prefix) {
                out.push(serde_json::from_str(v.value())?);
            }
        }
        Ok(out)
    }
}

fn kv_key(ns: &str, key: &str) -> String {
    format!("{ns}/{key}")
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

    /// Stores `data` content-addressed by its SHA-256 hex digest and returns the digest.
    ///
    /// # Errors
    /// Returns [`AgentError::Io`] on write failure.
    pub fn put(&self, data: &[u8]) -> AgentResult<String> {
        let hash = format!("{:x}", Sha256::digest(data));
        let path = self.object_path(&hash)?;
        if !path.exists() {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(&path, data)?;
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
        if format!("{:x}", Sha256::digest(&bytes)) != hash {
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
