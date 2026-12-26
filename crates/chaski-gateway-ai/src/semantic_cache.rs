//! In-memory vector [`SemanticCache`] plugin for the Chaski AI Gateway.
//!
//! Caches LLM responses by semantic cosine similarity over prompt text, avoiding redundant
//! model calls and token spend when agents send paraphrased or nearly identical prompts.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::Serialize;
use tokio::sync::RwLock;

use crate::gateway::{CacheLookup, SemanticCache};
use crate::types::{ChatCompletionRequest, ChatCompletionResponse};

/// Default feature-hash vector dimensionality.
pub const DEFAULT_CACHE_VECTOR_DIM: usize = 256;

/// Pluggable text embedding callback for [`InMemorySemanticCache`].
pub type CacheEmbedderFn = Arc<dyn Fn(&str) -> Vec<f32> + Send + Sync>;

/// Snapshot of semantic cache utilization and hit ratio.
#[derive(Debug, Clone, Serialize)]
pub struct SemanticCacheStats {
    /// Current number of cached entries.
    pub entries: usize,
    /// Maximum entry capacity.
    pub max_entries: usize,
    /// Minimum cosine similarity threshold required for a hit.
    pub similarity_threshold: f32,
    /// Cumulative cache hits.
    pub hits: u64,
    /// Cumulative cache misses.
    pub misses: u64,
}

#[derive(Debug, Clone)]
struct CacheEntry {
    scope: String,
    version: String,
    model: String,
    embedding: Vec<f32>,
    response: ChatCompletionResponse,
    inserted_at: Instant,
}

/// Thread-safe, TTL-bounded, cosine-similarity [`SemanticCache`] implementation.
pub struct InMemorySemanticCache {
    similarity_threshold: f32,
    ttl: Duration,
    max_entries: usize,
    embedder: CacheEmbedderFn,
    entries: RwLock<VecDeque<CacheEntry>>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl std::fmt::Debug for InMemorySemanticCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemorySemanticCache")
            .field("similarity_threshold", &self.similarity_threshold)
            .field("ttl", &self.ttl)
            .field("max_entries", &self.max_entries)
            .finish_non_exhaustive()
    }
}

impl Default for InMemorySemanticCache {
    fn default() -> Self {
        Self::new(0.85, Duration::from_secs(300), 512)
    }
}

impl InMemorySemanticCache {
    /// Creates an [`InMemorySemanticCache`] with the built-in offline n-gram feature embedder.
    #[must_use]
    pub fn new(similarity_threshold: f32, ttl: Duration, max_entries: usize) -> Self {
        Self {
            similarity_threshold: similarity_threshold.clamp(0.0, 1.0),
            ttl,
            max_entries: max_entries.max(1),
            embedder: Arc::new(|text| hash_embed(text, DEFAULT_CACHE_VECTOR_DIM)),
            entries: RwLock::new(VecDeque::new()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    /// Creates an [`InMemorySemanticCache`] with a custom embedding function.
    #[must_use]
    pub fn with_embedder(
        similarity_threshold: f32,
        ttl: Duration,
        max_entries: usize,
        embedder: CacheEmbedderFn,
    ) -> Self {
        Self {
            similarity_threshold: similarity_threshold.clamp(0.0, 1.0),
            ttl,
            max_entries: max_entries.max(1),
            embedder,
            entries: RwLock::new(VecDeque::new()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    /// Returns a telemetry snapshot of the semantic cache.
    pub async fn stats(&self) -> SemanticCacheStats {
        let count = self.entries.read().await.len();
        SemanticCacheStats {
            entries: count,
            max_entries: self.max_entries,
            similarity_threshold: self.similarity_threshold,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
        }
    }
}

#[async_trait]
impl SemanticCache for InMemorySemanticCache {
    async fn lookup(&self, req: &ChatCompletionRequest) -> Option<ChatCompletionResponse> {
        self.lookup_scoped("", req).await
    }
    async fn lookup_scoped(
        &self,
        scope: &str,
        req: &ChatCompletionRequest,
    ) -> Option<ChatCompletionResponse> {
        match self.lookup_versioned(scope, "", req).await {
            CacheLookup::Hit(response) => Some(response),
            CacheLookup::Stale | CacheLookup::Miss => None,
        }
    }
    async fn lookup_versioned(
        &self,
        scope: &str,
        version: &str,
        req: &ChatCompletionRequest,
    ) -> CacheLookup {
        let prompt = if scope.is_empty() {
            prompt_text(req)
        } else {
            req.messages
                .last()
                .map(|m| m.content.clone())
                .unwrap_or_default()
        };
        let qvec = (self.embedder)(&prompt);
        let entries = self.entries.read().await;
        let mut best: Option<(f32, &ChatCompletionResponse)> = None;
        let mut stale = false;

        for entry in entries.iter() {
            if entry.scope != scope
                || entry.model != req.model
                || entry.inserted_at.elapsed() >= self.ttl
            {
                continue;
            }
            let similarity = cosine_similarity(&qvec, &entry.embedding);
            if similarity <= 0.0 || similarity < self.similarity_threshold {
                continue;
            }
            if entry.version != version {
                stale = true;
            } else if best.is_none_or(|(best_score, _)| similarity > best_score) {
                best = Some((similarity, &entry.response));
            }
        }

        if let Some((_, resp)) = best {
            self.hits.fetch_add(1, Ordering::Relaxed);
            CacheLookup::Hit(resp.clone())
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            if stale {
                CacheLookup::Stale
            } else {
                CacheLookup::Miss
            }
        }
    }

    async fn store(&self, req: &ChatCompletionRequest, resp: &ChatCompletionResponse) {
        self.store_scoped("", req, resp).await;
    }
    async fn store_scoped(
        &self,
        scope: &str,
        req: &ChatCompletionRequest,
        resp: &ChatCompletionResponse,
    ) {
        self.store_versioned(scope, "", req, resp).await;
    }
    async fn store_versioned(
        &self,
        scope: &str,
        version: &str,
        req: &ChatCompletionRequest,
        resp: &ChatCompletionResponse,
    ) {
        let prompt = if scope.is_empty() {
            prompt_text(req)
        } else {
            req.messages
                .last()
                .map(|m| m.content.clone())
                .unwrap_or_default()
        };
        let embedding = (self.embedder)(&prompt);
        let mut entries = self.entries.write().await;
        // Outdated answers of this scope can never be used again.
        entries.retain(|e| {
            e.inserted_at.elapsed() < self.ttl && (e.scope != scope || e.version == version)
        });
        while entries.len() >= self.max_entries {
            entries.pop_front();
        }
        entries.push_back(CacheEntry {
            scope: scope.to_owned(),
            version: version.to_owned(),
            model: req.model.clone(),
            embedding,
            response: resp.clone(),
            inserted_at: Instant::now(),
        });
    }
}

fn prompt_text(req: &ChatCompletionRequest) -> String {
    req.messages
        .iter()
        .map(|m| format!("{}: {}", m.role, m.content))
        .collect::<Vec<_>>()
        .join("\n")
}

fn hash_embed(text: &str, dim: usize) -> Vec<f32> {
    let dim = dim.max(16);
    let mut vec = vec![0.0_f32; dim];
    let lower = text.to_lowercase();

    for word in lower
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() >= 2)
    {
        let idx = fnv1a_hash(word.as_bytes()) % dim;
        vec[idx] += 2.0;

        let chars: Vec<char> = word.chars().collect();
        if chars.len() >= 3 {
            for win in chars.windows(3) {
                let tri: String = win.iter().collect();
                let tidx = fnv1a_hash(tri.as_bytes()) % dim;
                vec[tidx] += 1.0;
            }
        }
    }

    let norm = vec.iter().map(|v| v * v).sum::<f32>().sqrt();
    if norm > f32::EPSILON {
        for v in &mut vec {
            *v /= norm;
        }
    }
    vec
}

fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }
    let mut dot = 0.0_f32;
    let mut na = 0.0_f32;
    let mut nb = 0.0_f32;
    for (&x, &y) in a.iter().zip(b.iter()) {
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    let denom = na.sqrt() * nb.sqrt();
    if denom <= f32::EPSILON {
        0.0
    } else {
        (dot / denom).clamp(0.0, 1.0)
    }
}

fn fnv1a_hash(bytes: &[u8]) -> usize {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    usize::try_from(hash % (usize::MAX as u64)).unwrap_or(0)
}
