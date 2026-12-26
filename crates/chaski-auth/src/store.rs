//! Durable `redb`-backed state store for Chaski security control-plane & cryptographic metadata.
//!
//! Ensures restart safety for:
//! - Ed25519 provenance public keys & `require_signed` policy
//! - PII Master KEK & per-subject wrapped DEKs / crypto-shredded tombstones
//! - Policy-as-Code Tool Sandbox policies
//! - SSRF Egress Firewall & Data-Plane Guardrail policies
//! - API keys (salted hashes only), ACL rules and the enforcement flag
//!
//! The database holds key material, so the file is readable by its owner only.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use chaski_log::LogError;
use chaski_log::snapshot::{StoreWriter, only_tables, write_store};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, TableHandle};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::replicated::ReplicatedStore;

const SECURITY_KV: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("security_kv");

/// Durable key-value store for security control-plane state (`security.redb`).
pub struct SecurityStore {
    db: Arc<Database>,
    fail_writes: AtomicBool,
    replication: OnceLock<Arc<ReplicatedStore>>,
}

impl std::fmt::Debug for SecurityStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecurityStore").finish_non_exhaustive()
    }
}

impl SecurityStore {
    /// Opens or creates `security.redb` at `path`.
    ///
    /// # Errors
    /// Returns an error if the database file cannot be created or opened.
    pub fn open(path: &Path) -> Result<Self, String> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        restrict_to_owner(path)?;
        let db = Database::create(path).map_err(|e| e.to_string())?;
        let write_txn = db.begin_write().map_err(|e| e.to_string())?;
        {
            let _ = write_txn
                .open_table(SECURITY_KV)
                .map_err(|e| e.to_string())?;
        }
        write_txn.commit().map_err(|e| e.to_string())?;
        Ok(Self {
            db: Arc::new(db),
            fail_writes: AtomicBool::new(false),
            replication: OnceLock::new(),
        })
    }

    /// Makes every write fail, so tests can check what callers do when storage is broken.
    #[doc(hidden)]
    pub fn set_fail_writes(&self, fail: bool) {
        self.fail_writes.store(fail, Ordering::Release);
    }

    /// Sends changes of the replicated sections through a cluster from now on.
    pub(crate) fn replicate_through(&self, cluster: Arc<ReplicatedStore>) {
        let _ = self.replication.set(cluster);
    }

    pub(crate) fn replication(&self) -> Option<&Arc<ReplicatedStore>> {
        self.replication.get()
    }

    /// Writes several values in one transaction.
    pub(crate) fn write_all(&self, values: &[(&str, &[u8])]) -> Result<(), String> {
        let write_txn = self.begin_write()?;
        {
            let mut table = write_txn
                .open_table(SECURITY_KV)
                .map_err(|e| e.to_string())?;
            for (key, value) in values {
                table.insert(*key, *value).map_err(|e| e.to_string())?;
            }
        }
        write_txn.commit().map_err(|e| e.to_string())
    }

    /// Removes several values in one transaction.
    pub(crate) fn remove_all(&self, keys: &[String]) -> Result<(), String> {
        let write_txn = self.begin_write()?;
        {
            let mut table = write_txn
                .open_table(SECURITY_KV)
                .map_err(|e| e.to_string())?;
            for key in keys {
                table.remove(key.as_str()).map_err(|e| e.to_string())?;
            }
        }
        write_txn.commit().map_err(|e| e.to_string())
    }

    fn begin_write(&self) -> Result<redb::WriteTransaction, String> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err("simulated storage write failure".to_owned());
        }
        self.db.begin_write().map_err(|e| e.to_string())
    }

    pub(crate) fn keys(&self) -> Result<Vec<String>, String> {
        let read_txn = self.db.begin_read().map_err(|e| e.to_string())?;
        let table = read_txn
            .open_table(SECURITY_KV)
            .map_err(|e| e.to_string())?;
        let entries = table.iter().map_err(|e| e.to_string())?;
        entries
            .map(|entry| {
                entry
                    .map(|(key, _)| key.value().to_owned())
                    .map_err(|e| e.to_string())
            })
            .collect()
    }

    /// Fixes the values whose key `include` accepts, for a cluster snapshot.
    pub(crate) fn export_where(
        &self,
        include: impl Fn(&str) -> bool,
    ) -> Result<StoreWriter, String> {
        let read_txn = self.db.begin_read().map_err(|e| e.to_string())?;
        only_tables(&read_txn, &[SECURITY_KV.name()]).map_err(|e| e.to_string())?;
        let table = read_txn
            .open_table(SECURITY_KV)
            .map_err(|e| e.to_string())?;
        let mut rows = Vec::new();
        for row in table.iter().map_err(|e| e.to_string())? {
            let (key, value) = row.map_err(|e| e.to_string())?;
            if include(key.value()) {
                rows.push((key.value().to_owned(), value.value().to_vec()));
            }
        }
        Ok(Box::new(move |path| {
            write_store(path, |to| {
                let failed = |e: redb::StorageError| LogError::Meta(e.to_string());
                let mut table = to
                    .open_table(SECURITY_KV)
                    .map_err(|e| LogError::Meta(e.to_string()))?;
                for (key, value) in &rows {
                    table
                        .insert(key.as_str(), value.as_slice())
                        .map_err(failed)?;
                }
                Ok(())
            })
        }))
    }

    /// Reads a JSON-encoded value by `key`, keeping "absent" and "unreadable" apart so that
    /// callers can refuse to start instead of silently falling back to permissive defaults.
    ///
    /// # Errors
    /// Returns an error if the read fails or the stored value cannot be decoded.
    pub fn load<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>, String> {
        chaski_core::RegistryStore::read(self, key)?.map_or(Ok(None), |bytes| {
            serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| format!("cannot decode '{key}': {e}"))
        })
    }

    /// Reads every value whose key starts with `prefix`, keyed by the rest of the key.
    ///
    /// # Errors
    /// Returns an error if the read fails or a stored value cannot be decoded.
    pub fn load_prefix<T: DeserializeOwned>(
        &self,
        prefix: &str,
    ) -> Result<HashMap<String, T>, String> {
        let read_txn = self.db.begin_read().map_err(|e| e.to_string())?;
        let table = read_txn
            .open_table(SECURITY_KV)
            .map_err(|e| e.to_string())?;
        let mut found = HashMap::new();
        for entry in table.range(prefix..).map_err(|e| e.to_string())? {
            let (key, value) = entry.map_err(|e| e.to_string())?;
            let Some(name) = key.value().strip_prefix(prefix) else {
                break;
            };
            let value = serde_json::from_slice(value.value())
                .map_err(|e| format!("cannot decode '{}': {e}", key.value()))?;
            found.insert(name.to_owned(), value);
        }
        Ok(found)
    }

    /// Writes one value per entry under `prefix` and deletes `removed`, in one transaction.
    ///
    /// # Errors
    /// Returns an error if serialization or the `redb` write transaction fails.
    pub fn put_prefix_and_remove<T: Serialize>(
        &self,
        prefix: &str,
        values: &HashMap<String, T>,
        removed: &[&str],
    ) -> Result<(), String> {
        let write_txn = self.begin_write()?;
        {
            let mut table = write_txn
                .open_table(SECURITY_KV)
                .map_err(|e| e.to_string())?;
            for (name, value) in values {
                let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
                table
                    .insert(format!("{prefix}{name}").as_str(), bytes.as_slice())
                    .map_err(|e| e.to_string())?;
            }
            for key in removed {
                table.remove(*key).map_err(|e| e.to_string())?;
            }
        }
        write_txn.commit().map_err(|e| e.to_string())
    }

    /// Reads a JSON-encoded value by `key`.
    #[must_use]
    pub fn get_json<T: DeserializeOwned>(&self, key: &str) -> Option<T> {
        let read_txn = self.db.begin_read().ok()?;
        let table = read_txn.open_table(SECURITY_KV).ok()?;
        let val = table.get(key).ok()??;
        serde_json::from_slice(val.value()).ok()
    }

    /// Persists a JSON-encoded value under `key` inside an ACID transaction.
    ///
    /// # Errors
    /// Returns an error if serialization or the `redb` write transaction fails.
    pub fn put_json<T: Serialize>(&self, key: &str, value: &T) -> Result<(), String> {
        let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
        chaski_core::RegistryStore::write(self, key, &bytes)
    }
}

impl chaski_core::RegistryStore for SecurityStore {
    fn export(&self, prefix: &str) -> Result<StoreWriter, String> {
        self.export_where(|key| key.starts_with(prefix))
    }

    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        let read_txn = self.db.begin_read().map_err(|e| e.to_string())?;
        let table = read_txn
            .open_table(SECURITY_KV)
            .map_err(|e| e.to_string())?;
        let value = table.get(key).map_err(|e| e.to_string())?;
        Ok(value.map(|v| v.value().to_vec()))
    }

    fn write(&self, key: &str, value: &[u8]) -> Result<(), String> {
        let write_txn = self.begin_write()?;
        {
            let mut table = write_txn
                .open_table(SECURITY_KV)
                .map_err(|e| e.to_string())?;
            table.insert(key, value).map_err(|e| e.to_string())?;
        }
        write_txn.commit().map_err(|e| e.to_string())
    }
}

/// Creates `path` with mode `0600` when missing and tightens an existing file.
#[cfg(unix)]
fn restrict_to_owner(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)
        .map_err(|e| e.to_string())?;
    let mode = file
        .metadata()
        .map_err(|e| e.to_string())?
        .permissions()
        .mode();
    if mode & 0o077 != 0 {
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[cfg(not(unix))]
#[allow(clippy::unnecessary_wraps)]
fn restrict_to_owner(_path: &Path) -> Result<(), String> {
    Ok(())
}
