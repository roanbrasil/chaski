//! `key_shared` consumer group dispatcher allowing more consumers than partitions
//! while strictly preserving per-key ordering and single-in-flight exclusivity per key.

use std::collections::{BTreeSet, HashMap};

use tokio::sync::RwLock;
use twox_hash::XxHash3_64;

/// Consistent-hash `key_shared` dispatcher for scaling slow LLM consumers beyond partition count.
#[derive(Debug, Default)]
pub struct KeySharedDispatcher {
    consumers: RwLock<BTreeSet<String>>,
    /// Maps active `partition_key` -> owning `consumer_id` while an event for that key is in-flight.
    in_flight_keys: RwLock<HashMap<String, String>>,
}

impl KeySharedDispatcher {
    /// Creates an empty [`KeySharedDispatcher`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a consumer instance in the `key_shared` group.
    pub async fn register_consumer(&self, consumer_id: impl Into<String>) {
        self.consumers.write().await.insert(consumer_id.into());
    }

    /// Unregisters a consumer instance and releases any in-flight keys it held.
    pub async fn unregister_consumer(&self, consumer_id: &str) {
        self.consumers.write().await.remove(consumer_id);
        self.in_flight_keys
            .write()
            .await
            .retain(|_, owner| owner != consumer_id);
    }

    /// Deterministically assigns `key` to a registered consumer via `XXH3_64` consistent hashing.
    pub async fn assign_consumer(&self, key: &str) -> Option<String> {
        let guard = self.consumers.read().await;
        if guard.is_empty() {
            return None;
        }
        let list: Vec<&String> = guard.iter().collect();
        let hash = XxHash3_64::oneshot(key.as_bytes());
        let idx = usize::try_from(hash % (list.len() as u64)).unwrap_or(0);
        Some(list[idx].clone())
    }

    /// Attempts to acquire exclusive in-flight processing for `key` on its assigned consumer.
    ///
    /// Returns `Some(consumer_id)` if `key` is free and acquired; `None` if `key` already has
    /// an in-flight event (preserving strict per-key ordering) or no consumers are registered.
    pub async fn try_acquire_key(&self, key: &str) -> Option<String> {
        let assigned = self.assign_consumer(key).await?;
        let mut inflight = self.in_flight_keys.write().await;
        if inflight.contains_key(key) {
            return None;
        }
        inflight.insert(key.to_owned(), assigned.clone());
        Some(assigned)
    }

    /// Releases `key` upon consumer ack/nack so the next event for `key` can be dispatched.
    pub async fn release_key(&self, key: &str) -> bool {
        self.in_flight_keys.write().await.remove(key).is_some()
    }

    /// Returns the number of registered consumers in this `key_shared` group.
    pub async fn consumer_count(&self) -> usize {
        self.consumers.read().await.len()
    }
}
