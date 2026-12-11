//! Air-gap-ready Vector Semantic Router plugin implementing [`SemanticRouter`].
//!
//! Embeds agent capabilities, descriptions, and incoming natural-language intents into
//! L2-normalized feature vectors (word unigrams + character trigrams via deterministic
//! feature hashing, or a custom embedding callback) and ranks candidates by cosine similarity.

use std::sync::Arc;

use async_trait::async_trait;
use serde::Serialize;

use crate::registry::{AgentCard, SemanticRouter};

/// Dimensionality of the built-in deterministic feature-hash embedding vector.
pub const DEFAULT_VECTOR_DIM: usize = 256;

/// Pluggable synchronous embedding function mapping text to a float vector.
pub type EmbedderFn = Arc<dyn Fn(&str) -> Vec<f32> + Send + Sync>;

/// Ranked match returned by [`CosineSemanticRouter::rank_candidates`].
#[derive(Debug, Clone, Serialize)]
pub struct SemanticRouteMatch {
    /// Candidate agent ID.
    pub agent_id: String,
    /// Cosine similarity score in `[0.0, 1.0]`.
    pub score: f32,
    /// Capability names advertised by this agent.
    pub capabilities: Vec<String>,
}

/// Vector cosine-similarity router implementing [`SemanticRouter`].
pub struct CosineSemanticRouter {
    min_similarity: f32,
    embedder: EmbedderFn,
}

impl std::fmt::Debug for CosineSemanticRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CosineSemanticRouter")
            .field("min_similarity", &self.min_similarity)
            .finish_non_exhaustive()
    }
}

impl Default for CosineSemanticRouter {
    fn default() -> Self {
        Self::new(0.15)
    }
}

impl CosineSemanticRouter {
    /// Creates a [`CosineSemanticRouter`] using the built-in deterministic offline embedder.
    #[must_use]
    pub fn new(min_similarity: f32) -> Self {
        Self {
            min_similarity,
            embedder: Arc::new(|text| hash_embed(text, DEFAULT_VECTOR_DIM)),
        }
    }

    /// Creates a [`CosineSemanticRouter`] with a custom embedding backend.
    #[must_use]
    pub fn with_embedder(min_similarity: f32, embedder: EmbedderFn) -> Self {
        Self {
            min_similarity,
            embedder,
        }
    }

    /// Ranks all `candidates` against `intent` in descending order of cosine similarity.
    #[must_use]
    pub fn rank_candidates(
        &self,
        intent: &str,
        candidates: &[AgentCard],
    ) -> Vec<SemanticRouteMatch> {
        let query_vec = (self.embedder)(intent);
        let mut ranked: Vec<SemanticRouteMatch> = candidates
            .iter()
            .map(|card| {
                let doc = agent_document(card);
                let doc_vec = (self.embedder)(&doc);
                let score = cosine_similarity(&query_vec, &doc_vec);
                SemanticRouteMatch {
                    agent_id: card.agent_id.clone(),
                    score,
                    capabilities: card.capabilities.iter().map(|c| c.name.clone()).collect(),
                }
            })
            .collect();
        ranked.sort_by(|a, b| b.score.total_cmp(&a.score));
        ranked
    }
}

#[async_trait]
impl SemanticRouter for CosineSemanticRouter {
    async fn select_agent(&self, intent: &str, candidates: &[AgentCard]) -> Option<String> {
        self.rank_candidates(intent, candidates)
            .into_iter()
            .find(|m| m.score >= self.min_similarity)
            .map(|m| m.agent_id)
    }
}

fn agent_document(card: &AgentCard) -> String {
    let mut parts = vec![card.agent_id.clone(), card.name.clone(), card.model.clone()];
    for cap in &card.capabilities {
        parts.push(cap.name.clone());
        parts.push(cap.description.clone());
    }
    for (k, v) in &card.metadata {
        parts.push(k.clone());
        parts.push(v.clone());
    }
    parts.join(" ")
}

/// Deterministic, zero-dependency feature-hashing embedder (word unigrams + character trigrams)
/// returning an L2-normalized vector of length `dim`.
#[must_use]
pub fn hash_embed(text: &str, dim: usize) -> Vec<f32> {
    let dim = dim.max(16);
    let mut vec = vec![0.0_f32; dim];
    let lower = text.to_lowercase();

    for word in lower
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() >= 2)
    {
        // Weight whole words higher than character trigrams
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

/// Computes cosine similarity between two equal-length vectors.
#[must_use]
pub fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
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
