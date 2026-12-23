//! Durable snapshots for small control-plane registries such as schedules and pipes.

use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::{BrokerError, BrokerResult};

/// Key-value storage that commits before returning.
pub trait RegistryStore: std::fmt::Debug + Send + Sync {
    /// Reads the bytes saved under `key`.
    ///
    /// # Errors
    /// Returns a description of the storage failure.
    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, String>;

    /// Durably replaces the bytes saved under `key`.
    ///
    /// # Errors
    /// Returns a description of the storage failure.
    fn write(&self, key: &str, value: &[u8]) -> Result<(), String>;
}

/// Where one registry keeps its snapshot. The default keeps nothing, for tests and embedding.
#[derive(Debug, Clone, Default)]
pub struct Durable(Option<(Arc<dyn RegistryStore>, &'static str)>);

impl Durable {
    /// Saves the registry in `store` under `key`.
    #[must_use]
    pub fn new(store: Arc<dyn RegistryStore>, key: &'static str) -> Self {
        Self(Some((store, key)))
    }

    /// Restores the last snapshot, or `T::default()` when nothing was saved.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if a snapshot exists but cannot be read.
    pub fn load<T: DeserializeOwned + Default>(&self) -> BrokerResult<T> {
        let Some((store, key)) = &self.0 else {
            return Ok(T::default());
        };
        store
            .read(key)
            .and_then(|bytes| {
                bytes.map_or_else(
                    || Ok(T::default()),
                    |bytes| serde_json::from_slice(&bytes).map_err(|e| e.to_string()),
                )
            })
            .map_err(|e| BrokerError::ControlPlane(format!("cannot restore '{key}': {e}")))
    }

    /// Commits `value`. Callers save before changing memory, so an acknowledged change survives a
    /// restart and a failed one is not half applied.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if the snapshot cannot be committed.
    pub fn save<T: Serialize>(&self, value: &T) -> BrokerResult<()> {
        let Some((store, key)) = &self.0 else {
            return Ok(());
        };
        serde_json::to_vec(value)
            .map_err(|e| e.to_string())
            .and_then(|bytes| store.write(key, &bytes))
            .map_err(|e| BrokerError::ControlPlane(format!("cannot save '{key}': {e}")))
    }
}
