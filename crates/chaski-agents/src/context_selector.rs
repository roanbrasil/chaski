//! Minimum Sufficient Context Selector for Cost-Efficient LLM Agents.
//!
//! Approximates the constrained Information-Bottleneck / submodular context selection problem:
//!
//! ```text
//! minimize   sum_{c in Z} tokens(c)
//! subject to coverage(Z | q) >= 1 - epsilon   and   tokens(Z) <= token_budget
//! ```
//!
//! Uses cost-aware submodular greedy selection with Maximal Marginal Relevance (MMR) redundancy
//! penalty and entity-coverage gain, stopping early as soon as the estimated decision coverage
//! reaches `1.0 - max_error_epsilon`.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::semantic::cosine_similarity;

/// Single candidate knowledge chunk / evidence item available to the agent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextChunk {
    /// Unique chunk identifier (e.g. `"doc:osm-hotel-456#p1"`).
    pub chunk_id: String,
    /// Text content of the chunk.
    pub content: String,
    /// Estimated token count of `content`.
    pub token_count: u64,
    /// Semantic embedding vector of this chunk.
    pub embedding: Vec<f32>,
    /// Optional domain entities referenced by this chunk (rewards novel entity coverage).
    #[serde(default)]
    pub entity_ids: HashSet<String>,
    /// Optional source reliability score in `[0.0, 1.0]` (defaults to `1.0`).
    #[serde(default = "default_reliability")]
    pub reliability: f32,
}

const fn default_reliability() -> f32 {
    1.0
}

/// Request parameters for minimum sufficient context selection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextSelectionRequest {
    /// Query semantic embedding vector.
    pub query_embedding: Vec<f32>,
    /// Candidate chunks available in the full context pool.
    pub candidates: Vec<ContextChunk>,
    /// Hard upper bound on selected tokens.
    pub token_budget: u64,
    /// Maximum tolerated error bound `epsilon` in `(0.0, 1.0)` -> stops early once estimated
    /// relevance coverage reaches `1.0 - max_error_epsilon` (defaults to `0.10`, i.e., 90% coverage).
    #[serde(default = "default_epsilon")]
    pub max_error_epsilon: f32,
    /// Redundancy penalty `lambda` in `[0.0, 1.0]` for MMR deduplication (defaults to `0.55`).
    #[serde(default = "default_redundancy_lambda")]
    pub redundancy_lambda: f32,
    /// Minimum query similarity for a chunk to be considered relevant (defaults to `0.25`).
    #[serde(default = "default_min_relevance")]
    pub min_relevance: f32,
}

const fn default_epsilon() -> f32 {
    0.10
}

const fn default_redundancy_lambda() -> f32 {
    0.55
}

const fn default_min_relevance() -> f32 {
    0.25
}

/// Selected chunk annotated with its marginal utility score.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SelectedContextChunk {
    /// Selected chunk identifier.
    pub chunk_id: String,
    /// Chunk text content.
    pub content: String,
    /// Token count of this chunk.
    pub token_count: u64,
    /// Query cosine similarity.
    pub relevance_score: f32,
    /// Marginal information gain after subtracting redundancy with already-selected chunks.
    pub marginal_gain: f32,
}

/// Result of selecting the minimum sufficient context subset `Z <= X`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextSelectionResult {
    /// Ordered minimum sufficient subset `Z`.
    pub selected: Vec<SelectedContextChunk>,
    /// Total tokens across all candidate chunks in `X`.
    pub total_candidate_tokens: u64,
    /// Total tokens in the selected subset `Z`.
    pub selected_tokens: u64,
    /// Tokens saved (`total_candidate_tokens - selected_tokens`).
    pub tokens_saved: u64,
    /// Ratio of tokens eliminated (`tokens_saved / total_candidate_tokens`).
    pub compression_ratio: f32,
    /// Achieved fraction of total positive candidate relevance mass in `[0.0, 1.0]`.
    pub achieved_coverage: f32,
    /// Estimated residual error bound (`1.0 - achieved_coverage`).
    pub estimated_error_bound: f32,
    /// True if selection stopped early upon meeting `1.0 - max_error_epsilon`.
    pub stopped_early: bool,
}

/// Cumulative operational metrics for [`MinimumContextSelector`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextSelectorStats {
    /// Total selection requests executed.
    pub selections_executed: u64,
    /// Cumulative candidate tokens evaluated.
    pub total_candidate_tokens: u64,
    /// Cumulative tokens selected.
    pub total_selected_tokens: u64,
    /// Cumulative tokens saved.
    pub total_tokens_saved: u64,
    /// Count of requests that satisfied the error bound early before exhausting `token_budget`.
    pub early_stops: u64,
}

/// Submodular, cost-aware Minimum Sufficient Context Selector.
#[derive(Debug, Default)]
pub struct MinimumContextSelector {
    selections_executed: AtomicU64,
    total_candidate_tokens: AtomicU64,
    total_selected_tokens: AtomicU64,
    total_tokens_saved: AtomicU64,
    early_stops: AtomicU64,
}

impl MinimumContextSelector {
    /// Creates a new [`MinimumContextSelector`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Selects the minimum sufficient subset `Z <= X` meeting `1.0 - max_error_epsilon` within
    /// `token_budget`.
    #[allow(clippy::cast_precision_loss)]
    pub fn select(&self, req: &ContextSelectionRequest) -> ContextSelectionResult {
        let total_candidate_tokens: u64 = req.candidates.iter().map(|c| c.token_count).sum();
        let epsilon = req.max_error_epsilon.clamp(0.01, 0.99);
        let coverage_target = 1.0 - epsilon;
        let lambda = req.redundancy_lambda.clamp(0.0, 1.0);
        let min_rel = req.min_relevance.clamp(0.0, 1.0);

        let relevances: Vec<f32> = req
            .candidates
            .iter()
            .map(|c| {
                let sim = cosine_similarity(&req.query_embedding, &c.embedding).max(0.0);
                sim * c.reliability.clamp(0.0, 1.0)
            })
            .collect();

        // Compute non-redundant relevant mass denominator by deduplicating near-identical items
        // into a reference mass so duplicate copies don't inflate the coverage denominator.
        let total_relevant_mass = compute_dedup_mass(&req.candidates, &relevances, min_rel);

        let mut remaining: Vec<usize> = (0..req.candidates.len())
            .filter(|&i| relevances[i] >= min_rel && req.candidates[i].token_count > 0)
            .collect();

        let mut selected_indices: Vec<usize> = Vec::new();
        let mut selected: Vec<SelectedContextChunk> = Vec::new();
        let mut covered_entities: HashSet<String> = HashSet::new();
        let mut selected_tokens: u64 = 0;
        let mut covered_mass: f32 = 0.0;
        let mut stopped_early = false;

        while !remaining.is_empty() {
            let best = pick_best_marginal_chunk(
                &remaining,
                &req.candidates,
                &relevances,
                &selected_indices,
                &covered_entities,
                req.token_budget.saturating_sub(selected_tokens),
                lambda,
            );
            let Some((rem_pos, idx, marginal_gain)) = best else {
                break;
            };
            remaining.swap_remove(rem_pos);

            let chunk = &req.candidates[idx];
            selected_tokens = selected_tokens.saturating_add(chunk.token_count);
            covered_mass += marginal_gain.max(0.0);
            for eid in &chunk.entity_ids {
                covered_entities.insert(eid.clone());
            }
            selected_indices.push(idx);
            selected.push(SelectedContextChunk {
                chunk_id: chunk.chunk_id.clone(),
                content: chunk.content.clone(),
                token_count: chunk.token_count,
                relevance_score: relevances[idx],
                marginal_gain,
            });

            if total_relevant_mass > f32::EPSILON
                && (covered_mass / total_relevant_mass) >= coverage_target
            {
                stopped_early = true;
                break;
            }
        }

        let achieved_coverage = if total_relevant_mass <= f32::EPSILON {
            1.0
        } else {
            (covered_mass / total_relevant_mass).clamp(0.0, 1.0)
        };
        let tokens_saved = total_candidate_tokens.saturating_sub(selected_tokens);
        let compression_ratio = if total_candidate_tokens == 0 {
            0.0
        } else {
            tokens_saved as f32 / total_candidate_tokens as f32
        };

        self.selections_executed.fetch_add(1, Ordering::Relaxed);
        self.total_candidate_tokens
            .fetch_add(total_candidate_tokens, Ordering::Relaxed);
        self.total_selected_tokens
            .fetch_add(selected_tokens, Ordering::Relaxed);
        self.total_tokens_saved
            .fetch_add(tokens_saved, Ordering::Relaxed);
        if stopped_early {
            self.early_stops.fetch_add(1, Ordering::Relaxed);
        }

        ContextSelectionResult {
            selected,
            total_candidate_tokens,
            selected_tokens,
            tokens_saved,
            compression_ratio,
            achieved_coverage,
            estimated_error_bound: (1.0 - achieved_coverage).max(0.0),
            stopped_early,
        }
    }

    /// Returns cumulative operational metrics.
    #[must_use]
    pub fn stats(&self) -> ContextSelectorStats {
        ContextSelectorStats {
            selections_executed: self.selections_executed.load(Ordering::Relaxed),
            total_candidate_tokens: self.total_candidate_tokens.load(Ordering::Relaxed),
            total_selected_tokens: self.total_selected_tokens.load(Ordering::Relaxed),
            total_tokens_saved: self.total_tokens_saved.load(Ordering::Relaxed),
            early_stops: self.early_stops.load(Ordering::Relaxed),
        }
    }
}

fn compute_dedup_mass(candidates: &[ContextChunk], relevances: &[f32], min_rel: f32) -> f32 {
    let mut accepted: Vec<usize> = Vec::new();
    let mut mass = 0.0_f32;
    for (i, &rel) in relevances.iter().enumerate() {
        if rel < min_rel || candidates[i].token_count == 0 {
            continue;
        }
        let max_sim = accepted
            .iter()
            .map(|&j| {
                cosine_similarity(&candidates[i].embedding, &candidates[j].embedding).max(0.0)
            })
            .fold(0.0_f32, f32::max);
        let novel_contribution = (rel * (1.0 - max_sim * 0.85)).max(0.0);
        if novel_contribution > 0.05 {
            mass += novel_contribution;
            accepted.push(i);
        }
    }
    mass
}

#[allow(clippy::cast_precision_loss)]
fn pick_best_marginal_chunk(
    remaining: &[usize],
    candidates: &[ContextChunk],
    relevances: &[f32],
    selected_indices: &[usize],
    covered_entities: &HashSet<String>,
    remaining_budget: u64,
    lambda: f32,
) -> Option<(usize, usize, f32)> {
    let mut best: Option<(usize, usize, f32, f32)> = None;

    for (rem_pos, &idx) in remaining.iter().enumerate() {
        let chunk = &candidates[idx];
        if chunk.token_count > remaining_budget {
            continue;
        }
        let max_sim = selected_indices
            .iter()
            .map(|&s| cosine_similarity(&chunk.embedding, &candidates[s].embedding).max(0.0))
            .fold(0.0_f32, f32::max);

        let novel_entities = chunk
            .entity_ids
            .iter()
            .filter(|e| !covered_entities.contains(*e))
            .count();
        let entity_bonus = if novel_entities > 0 { 0.10 } else { 0.0 };
        let marginal_gain = relevances[idx] - (lambda * max_sim) + entity_bonus;
        if marginal_gain <= 0.02 {
            continue;
        }
        let gain_per_token = marginal_gain / (chunk.token_count as f32);
        if best.is_none_or(|(_, _, _, best_score)| gain_per_token > best_score) {
            best = Some((rem_pos, idx, marginal_gain, gain_per_token));
        }
    }

    best.map(|(rem_pos, idx, gain, _)| (rem_pos, idx, gain))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selects_minimum_sufficient_context_and_eliminates_redundant_and_noisy_chunks() {
        let selector = MinimumContextSelector::new();
        let req = ContextSelectionRequest {
            query_embedding: vec![1.0, 0.0, 0.0],
            token_budget: 2000,
            max_error_epsilon: 0.15,
            redundancy_lambda: 0.65,
            min_relevance: 0.30,
            candidates: vec![
                // Concise, highly relevant chunk (300 tokens) -> MUST be selected
                ContextChunk {
                    chunk_id: "c-core".to_owned(),
                    content: "Hotel A is 1km from YUL, 4 stars, open.".to_owned(),
                    token_count: 300,
                    embedding: vec![0.99, 0.05, 0.0],
                    entity_ids: HashSet::from(["poi:hotel-a".to_owned()]),
                    reliability: 1.0,
                },
                // Redundant verbose duplicate of c-core (5000 tokens) -> MUST be skipped
                ContextChunk {
                    chunk_id: "c-redundant".to_owned(),
                    content: "Very long duplicated description of Hotel A...".to_owned(),
                    token_count: 5000,
                    embedding: vec![0.98, 0.06, 0.0],
                    entity_ids: HashSet::from(["poi:hotel-a".to_owned()]),
                    reliability: 1.0,
                },
                // Completely unrelated noise (20000 tokens) -> MUST be skipped
                ContextChunk {
                    chunk_id: "c-noise".to_owned(),
                    content: "Unrelated legal boilerplate...".to_owned(),
                    token_count: 20_000,
                    embedding: vec![0.0, 0.0, 1.0],
                    entity_ids: HashSet::new(),
                    reliability: 1.0,
                },
            ],
        };

        let res = selector.select(&req);
        assert_eq!(res.selected.len(), 1);
        assert_eq!(res.selected[0].chunk_id, "c-core");
        assert_eq!(res.selected_tokens, 300);
        assert_eq!(res.tokens_saved, 25_000);
        assert!(res.compression_ratio > 0.98);
        assert!(res.stopped_early);
        assert!(res.estimated_error_bound <= 0.15);

        let stats = selector.stats();
        assert_eq!(stats.selections_executed, 1);
        assert_eq!(stats.total_tokens_saved, 25_000);
        assert_eq!(stats.early_stops, 1);
    }
}
