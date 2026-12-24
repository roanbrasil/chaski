//! Long-term semantic vector memory store for AI agents (`VectorMemoryStore`).
//!
//! Stores textual memories scoped by `(namespace, agent_id, session_id)` with tags,
//! metadata, and optional TTL expiration, enabling hybrid top-K semantic recall via
//! cosine similarity.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use chaski_core::{RecordStore, normalize_namespace, now_ns};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{AgentError, AgentResult};
use crate::semantic::{DEFAULT_VECTOR_DIM, EmbedderFn, cosine_similarity, hash_embed};

/// System audit stream where agent memory mutations are recorded.
pub const MEMORY_AUDIT_STREAM: &str = "_sys.memory";

/// Request to insert or update a long-term memory entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertMemoryRequest {
    /// Optional caller-supplied ID; defaults to a `UUIDv7`.
    #[serde(default)]
    pub id: Option<String>,
    /// Namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Owning agent ID. The MCP tool fills in the calling agent when it is empty.
    #[serde(default)]
    pub agent_id: String,
    /// Optional conversation/session scope.
    #[serde(default)]
    pub session_id: Option<String>,
    /// Natural-language memory text to embed and store.
    pub content: String,
    /// Optional searchable tags.
    #[serde(default)]
    pub tags: Vec<String>,
    /// Arbitrary key-value metadata.
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
    /// Optional TTL in milliseconds (0 or `None` = no expiration).
    #[serde(default)]
    pub ttl_ms: Option<u64>,
}

/// Stored long-term memory record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryEntry {
    /// Unique memory ID.
    pub id: String,
    /// Namespace.
    pub namespace: String,
    /// Owning agent ID.
    pub agent_id: String,
    /// Optional session scope.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Stored text content.
    pub content: String,
    /// Attached tags.
    pub tags: Vec<String>,
    /// Metadata labels.
    pub metadata: BTreeMap<String, String>,
    /// Creation/update timestamp in nanoseconds.
    pub created_at_ns: i64,
    /// Optional expiration timestamp in nanoseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at_ns: Option<i64>,
}

/// Hybrid semantic + metadata search query.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemorySearchQuery {
    /// Namespace filter (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Optional agent ID filter.
    #[serde(default)]
    pub agent_id: Option<String>,
    /// Optional session ID filter.
    #[serde(default)]
    pub session_id: Option<String>,
    /// Natural-language query text.
    pub query: String,
    /// All listed tags must be present on matching entries.
    #[serde(default)]
    pub required_tags: Vec<String>,
    /// Maximum number of results to return (defaults to 5).
    #[serde(default = "default_top_k")]
    pub top_k: usize,
    /// Minimum cosine similarity threshold (defaults to `0.05`).
    #[serde(default = "default_min_sim")]
    pub min_similarity: f32,
}

const fn default_top_k() -> usize {
    5
}

const fn default_min_sim() -> f32 {
    0.05
}

/// Single semantic search match with cosine similarity score.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemorySearchHit {
    /// Matching memory entry.
    pub entry: MemoryEntry,
    /// Cosine similarity score in `[0.0, 1.0]`.
    pub score: f32,
}

#[derive(Debug, Clone)]
struct StoredMemory {
    entry: MemoryEntry,
    embedding: Vec<f32>,
}

type Memories = HashMap<String, StoredMemory>;

struct Inner {
    embedder: EmbedderFn,
    entries: RwLock<Memories>,
    /// Held while a change is saved, so changes reach the disk and the map in the same order.
    changing: Mutex<()>,
    saved: Option<Arc<dyn RecordStore>>,
}

/// Thread-safe, air-gap-ready long-term vector memory store for agents.
///
/// [`Self::open`] keeps every entry on disk. A change is saved before it becomes visible.
pub struct VectorMemoryStore {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for VectorMemoryStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VectorMemoryStore").finish_non_exhaustive()
    }
}

impl Default for VectorMemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

fn is_live(entry: &MemoryEntry, now: i64) -> bool {
    entry.expires_at_ns.is_none_or(|exp| exp > now)
}

impl Inner {
    fn embed(&self, content: &str, tags: &[String]) -> Vec<f32> {
        if tags.is_empty() {
            (self.embedder)(content)
        } else {
            (self.embedder)(&format!("{content} {}", tags.join(" ")))
        }
    }

    fn read(&self) -> RwLockReadGuard<'_, Memories> {
        self.entries.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, Memories> {
        self.entries.write().unwrap_or_else(PoisonError::into_inner)
    }

    fn put(&self, entry: MemoryEntry) -> AgentResult<MemoryEntry> {
        let embedding = self.embed(&entry.content, &entry.tags);
        let _changing = self.changing.lock().unwrap_or_else(PoisonError::into_inner);
        let taken = self.read().get(&entry.id).is_some_and(|old| {
            (&old.entry.namespace, &old.entry.agent_id) != (&entry.namespace, &entry.agent_id)
                && is_live(&old.entry, entry.created_at_ns)
        });
        if taken {
            return Err(AgentError::InvalidArgument(format!(
                "memory id '{}' is not available, choose another one",
                entry.id
            )));
        }
        if let Some(saved) = &self.saved {
            let value = serde_json::to_vec(&entry)?;
            saved.write(&entry.id, &value).map_err(AgentError::Store)?;
        }
        let stored = StoredMemory {
            entry: entry.clone(),
            embedding,
        };
        self.write().insert(entry.id.clone(), stored);
        Ok(entry)
    }

    fn remove(&self, ids: impl FnOnce(&Memories) -> Vec<String>) -> AgentResult<Vec<MemoryEntry>> {
        let _changing = self.changing.lock().unwrap_or_else(PoisonError::into_inner);
        let ids = ids(&self.read());
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        if let Some(saved) = &self.saved {
            saved.remove(&ids).map_err(AgentError::Store)?;
        }
        let mut entries = self.write();
        let removed = ids.iter().filter_map(|id| entries.remove(id));
        Ok(removed.map(|stored| stored.entry).collect())
    }
}

impl VectorMemoryStore {
    fn with(embedder: EmbedderFn, saved: Option<Arc<dyn RecordStore>>) -> Self {
        Self {
            inner: Arc::new(Inner {
                embedder,
                entries: RwLock::default(),
                changing: Mutex::default(),
                saved,
            }),
        }
    }

    /// Creates a [`VectorMemoryStore`] that keeps its entries in memory only, with the built-in
    /// offline n-gram feature embedder.
    #[must_use]
    pub fn new() -> Self {
        Self::with_embedder(Arc::new(|text| hash_embed(text, DEFAULT_VECTOR_DIM)))
    }

    /// Creates an in-memory [`VectorMemoryStore`] with a custom embedding backend.
    #[must_use]
    pub fn with_embedder(embedder: EmbedderFn) -> Self {
        Self::with(embedder, None)
    }

    /// Restores the entries in `saved`, which holds nothing else, and keeps it up to date.
    /// Expired entries are removed.
    ///
    /// # Errors
    /// Returns an error if an entry cannot be read.
    pub fn open(saved: Arc<dyn RecordStore>) -> AgentResult<Self> {
        let mut restored = Vec::new();
        for id in saved.keys().map_err(AgentError::Store)? {
            if let Some(value) = saved.read(&id).map_err(AgentError::Store)? {
                let entry: MemoryEntry = serde_json::from_slice(&value)
                    .map_err(|e| AgentError::Store(format!("cannot read memory '{id}': {e}")))?;
                restored.push(entry);
            }
        }
        let embedder: EmbedderFn = Arc::new(|text| hash_embed(text, DEFAULT_VECTOR_DIM));
        let store = Self::with(embedder, Some(saved));
        let entries = restored.into_iter().map(|entry| {
            let embedding = store.inner.embed(&entry.content, &entry.tags);
            (entry.id.clone(), StoredMemory { entry, embedding })
        });
        let entries = entries.collect();
        *store.inner.write() = entries;
        store.inner.remove(|entries| expired(entries, now_ns()))?;
        Ok(store)
    }

    /// Runs a change to its end, also when the caller goes away.
    async fn change<R: Send + 'static>(
        &self,
        change: impl FnOnce(&Inner) -> AgentResult<R> + Send + 'static,
    ) -> AgentResult<R> {
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || change(&inner))
            .await
            .map_err(|e| AgentError::Store(e.to_string()))?
    }

    /// Upserts a memory entry, computing its embedding vector.
    ///
    /// # Errors
    /// Returns an error if the entry cannot be saved, or if its ID belongs to another
    /// agent or namespace.
    pub async fn upsert(&self, req: UpsertMemoryRequest) -> AgentResult<MemoryEntry> {
        let now = now_ns();
        let id = req
            .id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("mem-{}", Uuid::now_v7()));
        let expires_at_ns = req.ttl_ms.filter(|&ms| ms > 0).map(|ms| {
            let ttl_ns = i64::try_from(ms.saturating_mul(1_000_000)).unwrap_or(i64::MAX);
            now.saturating_add(ttl_ns)
        });
        let entry = MemoryEntry {
            id,
            namespace: normalize_namespace(&req.namespace),
            agent_id: req.agent_id,
            session_id: req.session_id,
            content: req.content,
            tags: req.tags,
            metadata: req.metadata,
            created_at_ns: now,
            expires_at_ns,
        };
        self.change(move |inner| inner.put(entry)).await
    }

    /// Performs hybrid top-K semantic search filtered by namespace, agent/session scope,
    /// required tags, and TTL validity at `current_ns`.
    #[must_use]
    pub fn search(&self, query: &MemorySearchQuery, current_ns: i64) -> Vec<MemorySearchHit> {
        let ns = normalize_namespace(&query.namespace);
        let qvec = (self.inner.embedder)(&query.query);
        let map = self.inner.read();

        let mut hits: Vec<MemorySearchHit> = map
            .values()
            .filter(|stored| {
                let e = &stored.entry;
                if e.namespace != ns {
                    return false;
                }
                if !is_live(e, current_ns) {
                    return false;
                }
                if let Some(aid) = &query.agent_id
                    && e.agent_id != *aid
                {
                    return false;
                }
                if let Some(sid) = &query.session_id
                    && e.session_id.as_deref() != Some(sid.as_str())
                {
                    return false;
                }
                query
                    .required_tags
                    .iter()
                    .all(|tag| e.tags.iter().any(|t| t == tag))
            })
            .filter_map(|stored| {
                let score = cosine_similarity(&qvec, &stored.embedding);
                (score >= query.min_similarity).then(|| MemorySearchHit {
                    entry: stored.entry.clone(),
                    score,
                })
            })
            .collect();

        hits.sort_by(|a, b| b.score.total_cmp(&a.score));
        hits.truncate(query.top_k.max(1));
        hits
    }

    /// Retrieves a single memory entry by ID if present and not expired.
    #[must_use]
    pub fn get(&self, id: &str) -> Option<MemoryEntry> {
        let now = now_ns();
        self.inner
            .read()
            .get(id)
            .filter(|s| is_live(&s.entry, now))
            .map(|s| s.entry.clone())
    }

    /// Deletes a memory entry by ID and returns it if it existed.
    ///
    /// # Errors
    /// Returns an error if the change cannot be saved. The entry then still exists.
    pub async fn delete(&self, id: &str) -> AgentResult<Option<MemoryEntry>> {
        let id = id.to_owned();
        let known = |id: String| {
            move |entries: &Memories| {
                entries
                    .contains_key(&id)
                    .then_some(id)
                    .into_iter()
                    .collect()
            }
        };
        self.change(move |inner| inner.remove(known(id)))
            .await
            .map(|mut removed| removed.pop())
    }

    /// Removes all TTL-expired entries at `current_ns`, returning the number pruned.
    ///
    /// # Errors
    /// Returns an error if the change cannot be saved.
    pub async fn prune_expired(&self, current_ns: i64) -> AgentResult<usize> {
        self.change(move |inner| inner.remove(|entries| expired(entries, current_ns)))
            .await
            .map(|removed| removed.len())
    }
}

fn expired(entries: &Memories, now: i64) -> Vec<String> {
    entries
        .iter()
        .filter(|(_, stored)| !is_live(&stored.entry, now))
        .map(|(id, _)| id.clone())
        .collect()
}
