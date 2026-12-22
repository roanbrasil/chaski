//! Durable `redb`-backed state store for Chaski security control-plane & cryptographic metadata.
//!
//! Ensures restart safety for:
//! - Ed25519 provenance public keys & `require_signed` policy
//! - PII Master KEK & per-subject wrapped DEKs / crypto-shredded tombstones
//! - Policy-as-Code Tool Sandbox policies
//! - SSRF Egress Firewall & Data-Plane Guardrail policies

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::Serialize;
use serde::de::DeserializeOwned;

const SECURITY_KV: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("security_kv");

/// Durable key-value store for security control-plane state (`security.redb`).
pub struct SecurityStore {
    db: Arc<Database>,
    fail_writes: AtomicBool,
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
        })
    }

    /// Injects simulated storage write failures for chaos/fault-injection testing.
    #[doc(hidden)]
    pub fn set_fail_writes(&self, fail: bool) {
        self.fail_writes.store(fail, Ordering::Release);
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
        if self.fail_writes.load(Ordering::Acquire) {
            return Err("simulated storage write failure".to_owned());
        }
        let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
        let write_txn = self.db.begin_write().map_err(|e| e.to_string())?;
        {
            let mut table = write_txn
                .open_table(SECURITY_KV)
                .map_err(|e| e.to_string())?;
            table
                .insert(key, bytes.as_slice())
                .map_err(|e| e.to_string())?;
        }
        write_txn.commit().map_err(|e| e.to_string())?;
        Ok(())
    }
}
