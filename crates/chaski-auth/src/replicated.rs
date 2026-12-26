//! Replication of security state between the members of a cluster.
//!
//! One change is one Raft control entry that carries a whole section, for example all ACL rules,
//! and the version it replaces. Every member applies the entries in log order. An entry based on
//! an older version is ignored on every member alike, so two administrators cannot overwrite each
//! other's change. Secrets travel in the form in which they are stored: API keys as salted hashes.
//!
//! PII data keys are left out on purpose. The Raft log would keep a copy of a key that crypto
//! shredding must destroy.

use std::sync::{Arc, OnceLock, Weak};

use chaski_core::{Broker, ControlHandler};
use chaski_log::snapshot::StoreWriter;
use chaski_log::{LogError, LogResult};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::store::SecurityStore;

const VERSION_PREFIX: &str = "cluster.version.";

/// One replicated change of a section.
#[derive(Debug, Serialize, Deserialize)]
struct Change {
    id: String,
    key: String,
    /// Version of the section that this change replaces.
    base: u64,
    /// The section as JSON text.
    value: String,
}

/// Version of a section and the change that produced it.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Version {
    number: u64,
    id: String,
}

/// Reloads a section into memory after a replicated change.
#[async_trait::async_trait]
pub trait Refresh: Send + Sync {
    /// Reads the section stored under `key` again.
    ///
    /// # Errors
    /// Returns why the section cannot be used. The node then stops applying entries.
    async fn refresh(&self, key: &str) -> Result<(), String>;
}

/// Applies replicated sections to one [`SecurityStore`] and proposes new ones.
pub struct ReplicatedStore {
    store: Arc<SecurityStore>,
    kind: String,
    keys: &'static [&'static str],
    broker: OnceLock<Weak<Broker>>,
    /// Held while an entry is written and loaded, so memory is never behind a version just read.
    applying: Mutex<Option<Weak<dyn Refresh>>>,
}

impl std::fmt::Debug for ReplicatedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicatedStore")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

impl ReplicatedStore {
    /// Replicates the sections `keys` of `store` as entries of `kind`.
    ///
    /// Give the result to the broker as the handler of `kind` before the node recovers.
    #[must_use]
    pub fn new(store: Arc<SecurityStore>, kind: &str, keys: &'static [&'static str]) -> Arc<Self> {
        Arc::new(Self {
            store,
            kind: kind.to_owned(),
            keys,
            broker: OnceLock::new(),
            applying: Mutex::new(None),
        })
    }

    /// The store behind this handler.
    #[must_use]
    pub fn store(&self) -> &Arc<SecurityStore> {
        &self.store
    }

    /// Sends later changes of the store through `broker` and keeps `memory` up to date. Loads
    /// what was applied since `memory` was built.
    ///
    /// # Errors
    /// Returns why a section cannot be loaded.
    pub async fn attach(
        self: &Arc<Self>,
        broker: &Arc<Broker>,
        memory: &Arc<dyn Refresh>,
    ) -> Result<(), String> {
        let mut applying = self.applying.lock().await;
        *applying = Some(Arc::downgrade(memory));
        for key in self.keys {
            memory.refresh(key).await?;
        }
        drop(applying);
        let _ = self.broker.set(Arc::downgrade(broker));
        self.store.replicate_through(Arc::clone(self));
        Ok(())
    }

    fn version(&self, key: &str) -> Result<Version, String> {
        Ok(self
            .store
            .load(&format!("{VERSION_PREFIX}{key}"))?
            .unwrap_or_default())
    }

    async fn propose(&self, key: &str, base: u64, value: String) -> Result<(), String> {
        let broker = self
            .broker
            .get()
            .and_then(Weak::upgrade)
            .ok_or("the broker is shutting down")?;
        let id = Uuid::now_v7().to_string();
        let body = serde_json::to_string(&Change {
            id: id.clone(),
            key: key.to_owned(),
            base,
            value,
        })
        .map_err(|e| e.to_string())?;
        broker
            .replicate_control(&self.kind, body)
            .await
            .map_err(|e| e.to_string())?;
        if self.version(key)?.id == id {
            Ok(())
        } else {
            Err("another change was applied first, try again".to_owned())
        }
    }
}

#[async_trait::async_trait]
impl ControlHandler for ReplicatedStore {
    async fn apply(&self, kind: &str, body: &str) -> LogResult<()> {
        let change: Change = serde_json::from_str(body)?;
        if kind != self.kind || !self.keys.contains(&change.key.as_str()) {
            return Err(LogError::Raft(format!(
                "unknown security entry '{kind}' for '{}'",
                change.key
            )));
        }
        let applying = self.applying.lock().await;
        // Also skips an entry that is delivered again after a restart.
        if self.version(&change.key).map_err(LogError::Meta)?.number != change.base {
            return Ok(());
        }
        let version = serde_json::to_vec(&Version {
            number: change.base + 1,
            id: change.id,
        })?;
        self.store
            .write_all(&[
                (change.key.as_str(), change.value.as_bytes()),
                (&format!("{VERSION_PREFIX}{}", change.key), &version),
            ])
            .map_err(LogError::Meta)?;
        if let Some(memory) = applying.as_ref().and_then(Weak::upgrade) {
            memory.refresh(&change.key).await.map_err(LogError::Meta)?;
        }
        Ok(())
    }

    fn export(&self) -> LogResult<StoreWriter> {
        // The same file holds PII data keys. They must stay out: a copy in a package would outlive
        // the crypto shredding that destroys them.
        self.store
            .export_where(|key| {
                let section = key.strip_prefix(VERSION_PREFIX).unwrap_or(key);
                self.keys.contains(&section)
            })
            .map_err(LogError::Meta)
    }
}

/// A change of one section that has started. Create it before reading the current state.
#[derive(Debug)]
pub struct Edit<'a> {
    store: Option<&'a Arc<SecurityStore>>,
    key: &'static str,
    base: u64,
}

impl<'a> Edit<'a> {
    /// Starts a change of `key`. Without a store the state lives in memory only.
    ///
    /// # Errors
    /// Returns an error if the current version cannot be read.
    pub async fn begin(
        store: Option<&'a Arc<SecurityStore>>,
        key: &'static str,
    ) -> Result<Self, String> {
        let base = match store.and_then(|s| s.replication()) {
            Some(cluster) => {
                let _applying = cluster.applying.lock().await;
                cluster.version(key)?.number
            }
            None => 0,
        };
        Ok(Self { store, key, base })
    }

    /// Saves the section. Returns `true` if a cluster applied it, which also updated the memory
    /// of this node. After `false` the caller updates its own memory.
    ///
    /// # Errors
    /// Returns an error if the change is not stored: a failed write, a node that is not the
    /// leader, no majority, or another change that came first.
    pub async fn save<T: Serialize + Sync>(self, value: &T) -> Result<bool, String> {
        let Some(store) = self.store else {
            return Ok(false);
        };
        let Some(cluster) = store.replication() else {
            store.put_json(self.key, value)?;
            return Ok(false);
        };
        let value = serde_json::to_string(value).map_err(|e| e.to_string())?;
        cluster.propose(self.key, self.base, value).await?;
        Ok(true)
    }
}
