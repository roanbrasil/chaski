//! Broker-managed Consumer Inbox Deduplication & Outbox Batch Flush helpers (`#116`).
//!
//! Solves the dual-write / at-least-once duplicate problem without forcing every agent
//! service to maintain its own deduplication database:
//! - **Outbox batch flush**: relays batches of outbox rows into a stream while reporting
//!   per-item `published`, `deduplicated`, or `error` outcomes.
//! - **Consumer inbox claim**: atomically checks and records `(consumer_group, source, event_id)`
//!   with a configurable TTL so duplicate deliveries are absorbed cleanly across restarts/rebalances.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use crate::envelope::now_ns;

/// Request to atomically claim an event in a consumer group's deduplication inbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InboxClaimRequest {
    /// `CloudEvents` `source` attribute.
    #[serde(default)]
    pub source: String,
    /// `CloudEvents` `id` attribute.
    pub event_id: String,
    /// Optional deduplication retention window in milliseconds (defaults to 24h).
    #[serde(default = "default_inbox_ttl_ms")]
    pub ttl_ms: u64,
}

const fn default_inbox_ttl_ms() -> u64 {
    86_400_000
}

/// Result of attempting to claim `(source, event_id)` in a consumer inbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InboxClaimResponse {
    /// Consumer group name.
    pub consumer_group: String,
    /// Deduplication key (`<source>::<event_id>`).
    pub dedup_key: String,
    /// `true` if this event was already claimed within its TTL window (caller should skip).
    pub already_processed: bool,
    /// Timestamp (ns) when the event was first claimed.
    pub first_claimed_at_ns: i64,
    /// Expiration timestamp (ns) for this inbox entry.
    pub expires_at_ns: i64,
}

/// Live telemetry for a consumer group's deduplication inbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InboxStats {
    /// Consumer group name.
    pub consumer_group: String,
    /// Number of active unexpired keys currently tracked.
    pub active_keys: usize,
    /// Cumulative unique events claimed.
    pub total_claimed: u64,
    /// Cumulative duplicate deliveries absorbed.
    pub duplicates_absorbed: u64,
}

#[derive(Debug, Clone, Copy)]
struct InboxEntry {
    first_claimed_at_ns: i64,
    expires_at_ns: i64,
}

#[derive(Debug, Default)]
struct GroupInbox {
    entries: HashMap<(String, String), InboxEntry>,
    total_claimed: AtomicU64,
    duplicates_absorbed: AtomicU64,
}

/// In-memory TTL-bounded deduplication inbox store keyed by consumer group.
#[derive(Debug, Default)]
pub struct InboxStore {
    groups: RwLock<HashMap<String, GroupInbox>>,
}

impl InboxStore {
    /// Creates a new empty [`InboxStore`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Atomically checks and records `(source, event_id)` for `consumer_group`.
    pub async fn claim(&self, consumer_group: &str, req: &InboxClaimRequest) -> InboxClaimResponse {
        let ttl_ns = i64::try_from(req.ttl_ms.max(1))
            .unwrap_or(86_400_000)
            .saturating_mul(1_000_000);
        let dedup_key = format!("{}::{}", req.source, req.event_id);

        let mut guard = self.groups.write().await;
        let now = now_ns();
        let group = guard.entry(consumer_group.to_owned()).or_default();
        group.entries.retain(|_, v| v.expires_at_ns > now);

        let identity = (req.source.clone(), req.event_id.clone());
        if let Some(existing) = group.entries.get(&identity) {
            group.duplicates_absorbed.fetch_add(1, Ordering::Relaxed);
            return InboxClaimResponse {
                consumer_group: consumer_group.to_owned(),
                dedup_key,
                already_processed: true,
                first_claimed_at_ns: existing.first_claimed_at_ns,
                expires_at_ns: existing.expires_at_ns,
            };
        }

        let expires_at_ns = now.saturating_add(ttl_ns);
        group.entries.insert(
            identity,
            InboxEntry {
                first_claimed_at_ns: now,
                expires_at_ns,
            },
        );
        group.total_claimed.fetch_add(1, Ordering::Relaxed);

        InboxClaimResponse {
            consumer_group: consumer_group.to_owned(),
            dedup_key,
            already_processed: false,
            first_claimed_at_ns: now,
            expires_at_ns,
        }
    }

    /// Returns live deduplication stats for `consumer_group`.
    pub async fn stats(&self, consumer_group: &str) -> InboxStats {
        let mut guard = self.groups.write().await;
        let now = now_ns();
        let Some(group) = guard.get_mut(consumer_group) else {
            return InboxStats {
                consumer_group: consumer_group.to_owned(),
                active_keys: 0,
                total_claimed: 0,
                duplicates_absorbed: 0,
            };
        };
        group.entries.retain(|_, v| v.expires_at_ns > now);
        InboxStats {
            consumer_group: consumer_group.to_owned(),
            active_keys: group.entries.len(),
            total_claimed: group.total_claimed.load(Ordering::Relaxed),
            duplicates_absorbed: group.duplicates_absorbed.load(Ordering::Relaxed),
        }
    }
}

#[tokio::test]
async fn distinct_sources_with_delimiters_are_independent() {
    let store = InboxStore::new();
    let claim = |source: &str, id: &str| InboxClaimRequest {
        source: source.into(),
        event_id: id.into(),
        ttl_ms: 60_000,
    };
    let first = claim("a::b", "c");
    assert!(!store.claim("g", &first).await.already_processed);
    assert!(
        !store
            .claim("g", &claim("a", "b::c"))
            .await
            .already_processed
    );
    assert!(store.claim("g", &first).await.already_processed);
    assert_eq!(store.stats("g").await.active_keys, 2);
}
