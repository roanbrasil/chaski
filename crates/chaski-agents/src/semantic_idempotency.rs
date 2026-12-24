//! Semantic Idempotency & Event Deduplication for Event-Driven Agentic Architectures.
//!
//! Traditional idempotency keys only catch exact `event_id` retries. In multi-source agentic
//! architectures, two structurally different events with different IDs and schemas can describe
//! the exact same real-world occurrence:
//!
//! - `{"eventId": "A123", "type": "HotelClosed", "hotelId": "456"}`
//! - `{"eventId": "B789", "type": "PropertyStatusChanged", "propertyId": "456", "status": "PERMANENTLY_CLOSED"}`
//!
//! [`SemanticIdempotencyEngine`] correlates events by `(namespace, entity_id)`, temporal window,
//! canonical effect, and intent embedding similarity so consumer agents can:
//! 1. Reuse the prior decision without re-running expensive LLM reasoning,
//! 2. Distinguish **same-source duplicates** from **independent multi-source corroboration**
//!    (preserving both events as auditable evidence), and
//! 3. Treat events outside the temporal window or with a distinct effect as **legitimate new
//!    occurrences**.

use std::collections::{HashMap, HashSet};
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::semantic::cosine_similarity;

/// Inbound event candidate evaluated for semantic idempotency and deduplication.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SemanticEventCandidate {
    /// Unique event identifier from the producer.
    pub event_id: String,
    /// Tenant namespace (strict isolation boundary).
    pub namespace: String,
    /// Originating producer/feed identifier (used to distinguish duplicate vs. corroboration).
    pub source: String,
    /// Event schema/type name (e.g. `"HotelClosed"` vs `"PropertyStatusChanged"`).
    pub event_type: String,
    /// Canonical domain entity identifier (e.g. `"hotel:456"`).
    pub entity_id: String,
    /// Normalized semantic effect label (e.g. `"permanently_closed"`), optional if embedding is used.
    #[serde(default)]
    pub canonical_effect: String,
    /// Optional semantic embedding vector representing the event's intent/effect.
    #[serde(default)]
    pub intent_embedding: Vec<f32>,
    /// Model and revision that produced `intent_embedding`. Vectors of different models are
    /// never compared, and neither is a declared model with an undeclared one.
    #[serde(default)]
    pub embedding_model: Option<String>,
    /// Event timestamp in Unix seconds.
    pub occurred_at_secs: u64,
    /// Optional agent decision/validation payload to cache when this event is processed as new.
    #[serde(default)]
    pub decision_payload: Option<serde_json::Value>,
    /// Estimated LLM tokens saved when a duplicate/corroboration reuses the prior decision.
    #[serde(default)]
    pub estimated_tokens_saved: u64,
}

/// Classification of an inbound event by [`SemanticIdempotencyEngine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdempotencyOutcome {
    /// No semantically equivalent event within the temporal window; processed as new.
    ProcessedNew,
    /// Exact `event_id` retry already recorded.
    ExactDuplicate,
    /// Different `event_id` from the same source with equivalent entity/intent in window.
    SemanticDuplicate,
    /// Different `event_id` from an *independent* source confirming the same real-world fact.
    IndependentCorroboration,
}

/// Independent or duplicate event preserved as auditable evidence on a canonical record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CorroboratingEvidence {
    /// Corroborating event ID.
    pub event_id: String,
    /// Producer source identifier.
    pub source: String,
    /// Original event type.
    pub event_type: String,
    /// Event timestamp in Unix seconds.
    pub occurred_at_secs: u64,
}

/// Canonical deduplicated event record with attached decision and corroborating evidence.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdempotencyRecord {
    /// First-seen `event_id` acting as the canonical identifier.
    pub canonical_event_id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Canonical domain entity ID.
    pub entity_id: String,
    /// Primary producer source.
    pub primary_source: String,
    /// Primary event type.
    pub primary_event_type: String,
    /// Normalized semantic effect.
    pub canonical_effect: String,
    /// Intent embedding of the canonical event.
    pub intent_embedding: Vec<f32>,
    /// Model and revision that produced `intent_embedding`.
    #[serde(default)]
    pub embedding_model: Option<String>,
    /// Timestamp (Unix seconds) of the canonical occurrence.
    pub occurred_at_secs: u64,
    /// Cached agent decision/validation result reused for duplicates & corroborations.
    pub decision_payload: Option<serde_json::Value>,
    /// Independent or duplicate events preserved as evidence.
    pub corroborating_events: Vec<CorroboratingEvidence>,
}

/// Result returned for each evaluated [`SemanticEventCandidate`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdempotencyEvaluation {
    /// Classification outcome.
    pub outcome: IdempotencyOutcome,
    /// Canonical event ID (either the candidate's own ID if new, or the matched prior ID).
    pub canonical_event_id: String,
    /// Cosine similarity between intent embeddings when matched semantically.
    pub similarity: Option<f32>,
    /// Reused prior agent decision payload, if any.
    pub reused_decision: Option<serde_json::Value>,
    /// Total distinct corroborating evidence events attached to this canonical record.
    pub corroboration_count: usize,
}

/// Aggregate operational & research metrics for semantic idempotency.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SemanticIdempotencyStats {
    /// Total events evaluated.
    pub total_evaluated: u64,
    /// Events processed as genuinely new occurrences.
    pub processed_new: u64,
    /// Exact `event_id` duplicates suppressed.
    pub exact_duplicates: u64,
    /// Same-source semantic duplicates suppressed.
    pub semantic_duplicates: u64,
    /// Multi-source independent corroborations linked as evidence without re-execution.
    pub independent_corroborations: u64,
    /// Cumulative estimated LLM tokens saved via semantic deduplication.
    pub tokens_saved: u64,
    /// Comparisons refused because the vectors came from different embedding models.
    #[serde(default)]
    pub embedding_model_rejections: u64,
}

#[derive(Debug, Default)]
struct EngineStore {
    /// `(namespace, event_id)` -> `canonical_event_id` for O(1) exact duplicate checks.
    seen_event_ids: HashMap<(String, String), String>,
    /// `(namespace, entity_id)` -> list of canonical records for that entity.
    by_entity: HashMap<(String, String), Vec<IdempotencyRecord>>,
    /// Distinct sources observed per canonical event ID for corroboration tracking.
    sources_by_canonical: HashMap<(String, String), HashSet<String>>,
}

/// Engine for Semantic Idempotency, Event Deduplication, and Multi-Source Evidence Preservation.
#[derive(Debug)]
pub struct SemanticIdempotencyEngine {
    store: RwLock<EngineStore>,
    similarity_threshold: f32,
    temporal_window_secs: u64,
    total_evaluated: AtomicU64,
    processed_new: AtomicU64,
    exact_duplicates: AtomicU64,
    semantic_duplicates: AtomicU64,
    independent_corroborations: AtomicU64,
    tokens_saved: AtomicU64,
    embedding_model_rejections: AtomicU64,
}

impl Default for SemanticIdempotencyEngine {
    fn default() -> Self {
        Self::new(0.85, 86_400)
    }
}

impl SemanticIdempotencyEngine {
    /// Creates a new [`SemanticIdempotencyEngine`] with the given embedding `similarity_threshold`
    /// and `temporal_window_secs` (events further apart than this window are treated as distinct
    /// real-world occurrences).
    #[must_use]
    pub fn new(similarity_threshold: f32, temporal_window_secs: u64) -> Self {
        Self {
            store: RwLock::new(EngineStore::default()),
            similarity_threshold: similarity_threshold.clamp(0.0, 1.0),
            temporal_window_secs,
            total_evaluated: AtomicU64::new(0),
            processed_new: AtomicU64::new(0),
            exact_duplicates: AtomicU64::new(0),
            semantic_duplicates: AtomicU64::new(0),
            independent_corroborations: AtomicU64::new(0),
            tokens_saved: AtomicU64::new(0),
            embedding_model_rejections: AtomicU64::new(0),
        }
    }

    /// Evaluates an inbound [`SemanticEventCandidate`], returning whether it should be processed
    /// as new or deduplicated/corroborated against a prior canonical record.
    pub fn evaluate(&self, candidate: SemanticEventCandidate) -> IdempotencyEvaluation {
        self.total_evaluated.fetch_add(1, Ordering::Relaxed);
        let mut store = self
            .store
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        let ns_evt = (candidate.namespace.clone(), candidate.event_id.clone());
        if let Some(canonical_id) = store.seen_event_ids.get(&ns_evt).cloned() {
            self.exact_duplicates.fetch_add(1, Ordering::Relaxed);
            self.tokens_saved
                .fetch_add(candidate.estimated_tokens_saved, Ordering::Relaxed);
            let (reused_decision, corroboration_count) = store
                .by_entity
                .get(&(candidate.namespace, candidate.entity_id))
                .and_then(|list| {
                    list.iter()
                        .find(|r| r.canonical_event_id == canonical_id)
                        .map(|r| (r.decision_payload.clone(), r.corroborating_events.len()))
                })
                .unwrap_or((None, 0));
            return IdempotencyEvaluation {
                outcome: IdempotencyOutcome::ExactDuplicate,
                canonical_event_id: canonical_id,
                similarity: Some(1.0),
                reused_decision,
                corroboration_count,
            };
        }

        let entity_key = (candidate.namespace.clone(), candidate.entity_id.clone());
        if let Some(eval) = self.try_match_existing(&mut store, &entity_key, &candidate) {
            store
                .seen_event_ids
                .insert(ns_evt, eval.canonical_event_id.clone());
            return eval;
        }

        // No match within temporal window -> record as brand-new canonical occurrence.
        let canonical_id = candidate.event_id.clone();
        let mut sources = HashSet::new();
        sources.insert(candidate.source.clone());
        store
            .sources_by_canonical
            .insert((candidate.namespace.clone(), canonical_id.clone()), sources);
        store.seen_event_ids.insert(ns_evt, canonical_id.clone());
        store
            .by_entity
            .entry(entity_key)
            .or_default()
            .push(IdempotencyRecord {
                canonical_event_id: canonical_id.clone(),
                namespace: candidate.namespace,
                entity_id: candidate.entity_id,
                primary_source: candidate.source,
                primary_event_type: candidate.event_type,
                canonical_effect: candidate.canonical_effect,
                intent_embedding: candidate.intent_embedding,
                embedding_model: candidate.embedding_model,
                occurred_at_secs: candidate.occurred_at_secs,
                decision_payload: candidate.decision_payload,
                corroborating_events: Vec::new(),
            });

        self.processed_new.fetch_add(1, Ordering::Relaxed);
        IdempotencyEvaluation {
            outcome: IdempotencyOutcome::ProcessedNew,
            canonical_event_id: canonical_id,
            similarity: None,
            reused_decision: None,
            corroboration_count: 0,
        }
    }

    /// Forgets a new occurrence whose event was not stored, so that a retry is processed.
    pub fn forget(&self, namespace: &str, event_id: &str) {
        let mut store = self
            .store
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (namespace.to_owned(), event_id.to_owned());
        store.seen_event_ids.remove(&key);
        store.sources_by_canonical.remove(&key);
        for ((ns, _), records) in &mut store.by_entity {
            if ns == namespace {
                records.retain(|record| record.canonical_event_id != event_id);
            }
        }
    }

    fn try_match_existing(
        &self,
        store: &mut EngineStore,
        entity_key: &(String, String),
        candidate: &SemanticEventCandidate,
    ) -> Option<IdempotencyEvaluation> {
        let records = store.by_entity.get_mut(entity_key)?;
        let mut best_idx: Option<(usize, f32)> = None;

        for (idx, rec) in records.iter().enumerate() {
            let delta = candidate.occurred_at_secs.abs_diff(rec.occurred_at_secs);
            if delta > self.temporal_window_secs {
                continue;
            }
            let effect_match = !candidate.canonical_effect.is_empty()
                && !rec.canonical_effect.is_empty()
                && candidate
                    .canonical_effect
                    .eq_ignore_ascii_case(&rec.canonical_effect);
            let has_vectors =
                !candidate.intent_embedding.is_empty() && !rec.intent_embedding.is_empty();
            let same_model = candidate.embedding_model == rec.embedding_model;
            if has_vectors && !same_model {
                self.embedding_model_rejections
                    .fetch_add(1, Ordering::Relaxed);
            }
            let sim = if has_vectors && same_model {
                cosine_similarity(&candidate.intent_embedding, &rec.intent_embedding)
            } else if effect_match {
                1.0
            } else {
                0.0
            };
            if (effect_match || sim >= self.similarity_threshold)
                && best_idx.is_none_or(|(_, best_sim)| sim > best_sim)
            {
                best_idx = Some((idx, sim));
            }
        }

        let (idx, sim) = best_idx?;
        let rec = &mut records[idx];
        let canonical_id = rec.canonical_event_id.clone();
        let src_key = (candidate.namespace.clone(), canonical_id.clone());
        let is_new_source = store
            .sources_by_canonical
            .entry(src_key)
            .or_default()
            .insert(candidate.source.clone());

        rec.corroborating_events.push(CorroboratingEvidence {
            event_id: candidate.event_id.clone(),
            source: candidate.source.clone(),
            event_type: candidate.event_type.clone(),
            occurred_at_secs: candidate.occurred_at_secs,
        });

        let outcome = if is_new_source {
            self.independent_corroborations
                .fetch_add(1, Ordering::Relaxed);
            IdempotencyOutcome::IndependentCorroboration
        } else {
            self.semantic_duplicates.fetch_add(1, Ordering::Relaxed);
            IdempotencyOutcome::SemanticDuplicate
        };
        self.tokens_saved
            .fetch_add(candidate.estimated_tokens_saved, Ordering::Relaxed);

        Some(IdempotencyEvaluation {
            outcome,
            canonical_event_id: canonical_id,
            similarity: Some(sim),
            reused_decision: rec.decision_payload.clone(),
            corroboration_count: rec.corroborating_events.len(),
        })
    }

    /// Lists all canonical [`IdempotencyRecord`]s in `namespace`.
    #[must_use]
    pub fn records(&self, namespace: &str) -> Vec<IdempotencyRecord> {
        let store = self
            .store
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        store
            .by_entity
            .iter()
            .filter(|((ns, _), _)| ns == namespace)
            .flat_map(|(_, recs)| recs.iter().cloned())
            .collect()
    }

    /// Returns aggregate operational metrics.
    #[must_use]
    pub fn stats(&self) -> SemanticIdempotencyStats {
        SemanticIdempotencyStats {
            total_evaluated: self.total_evaluated.load(Ordering::Relaxed),
            processed_new: self.processed_new.load(Ordering::Relaxed),
            exact_duplicates: self.exact_duplicates.load(Ordering::Relaxed),
            semantic_duplicates: self.semantic_duplicates.load(Ordering::Relaxed),
            independent_corroborations: self.independent_corroborations.load(Ordering::Relaxed),
            tokens_saved: self.tokens_saved.load(Ordering::Relaxed),
            embedding_model_rejections: self.embedding_model_rejections.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn hotel_closed_and_property_status_changed_corroborate_without_reexecution() {
        let engine = SemanticIdempotencyEngine::new(0.85, 3600);

        // 1. First event from supplier-a: HotelClosed
        let r1 = engine.evaluate(SemanticEventCandidate {
            event_id: "A123".to_owned(),
            namespace: "default".to_owned(),
            source: "supplier-a".to_owned(),
            event_type: "HotelClosed".to_owned(),
            entity_id: "hotel:456".to_owned(),
            canonical_effect: "permanently_closed".to_owned(),
            intent_embedding: vec![1.0, 0.0, 0.0],
            embedding_model: None,
            occurred_at_secs: 1_700_000_000,
            decision_payload: Some(json!({ "action": "delist_poi", "verified": true })),
            estimated_tokens_saved: 1500,
        });
        assert_eq!(r1.outcome, IdempotencyOutcome::ProcessedNew);
        assert_eq!(r1.canonical_event_id, "A123");

        // 2. Second event from independent supplier-b with different ID & schema:
        //    PropertyStatusChanged(PERMANENTLY_CLOSED) -> IndependentCorroboration!
        let r2 = engine.evaluate(SemanticEventCandidate {
            event_id: "B789".to_owned(),
            namespace: "default".to_owned(),
            source: "supplier-b".to_owned(),
            event_type: "PropertyStatusChanged".to_owned(),
            entity_id: "hotel:456".to_owned(),
            canonical_effect: String::new(), // matched purely via intent embedding!
            intent_embedding: vec![0.98, 0.10, 0.0],
            embedding_model: None,
            occurred_at_secs: 1_700_000_300,
            decision_payload: None,
            estimated_tokens_saved: 1500,
        });
        assert_eq!(r2.outcome, IdempotencyOutcome::IndependentCorroboration);
        assert_eq!(r2.canonical_event_id, "A123");
        assert_eq!(
            r2.reused_decision,
            Some(json!({ "action": "delist_poi", "verified": true }))
        );
        assert_eq!(r2.corroboration_count, 1);

        // 3. Same-source retry with different event_id -> SemanticDuplicate
        let r3 = engine.evaluate(SemanticEventCandidate {
            event_id: "A124".to_owned(),
            namespace: "default".to_owned(),
            source: "supplier-a".to_owned(),
            event_type: "HotelClosedV2".to_owned(),
            entity_id: "hotel:456".to_owned(),
            canonical_effect: "permanently_closed".to_owned(),
            intent_embedding: vec![0.99, 0.05, 0.0],
            embedding_model: None,
            occurred_at_secs: 1_700_000_400,
            decision_payload: None,
            estimated_tokens_saved: 1500,
        });
        assert_eq!(r3.outcome, IdempotencyOutcome::SemanticDuplicate);
        assert_eq!(r3.corroboration_count, 2);

        // 4. Exact retry of A123 -> ExactDuplicate
        let r4 = engine.evaluate(SemanticEventCandidate {
            event_id: "A123".to_owned(),
            namespace: "default".to_owned(),
            source: "supplier-a".to_owned(),
            event_type: "HotelClosed".to_owned(),
            entity_id: "hotel:456".to_owned(),
            canonical_effect: "permanently_closed".to_owned(),
            intent_embedding: vec![1.0, 0.0, 0.0],
            embedding_model: None,
            occurred_at_secs: 1_700_000_000,
            decision_payload: None,
            estimated_tokens_saved: 1500,
        });
        assert_eq!(r4.outcome, IdempotencyOutcome::ExactDuplicate);

        // 5. Same entity much later (outside 3600s window) -> ProcessedNew!
        let r5 = engine.evaluate(SemanticEventCandidate {
            event_id: "C999".to_owned(),
            namespace: "default".to_owned(),
            source: "supplier-a".to_owned(),
            event_type: "HotelClosed".to_owned(),
            entity_id: "hotel:456".to_owned(),
            canonical_effect: "permanently_closed".to_owned(),
            intent_embedding: vec![1.0, 0.0, 0.0],
            embedding_model: None,
            occurred_at_secs: 1_700_100_000,
            decision_payload: Some(json!({ "action": "reverify_closure" })),
            estimated_tokens_saved: 1500,
        });
        assert_eq!(r5.outcome, IdempotencyOutcome::ProcessedNew);

        let stats = engine.stats();
        assert_eq!(stats.total_evaluated, 5);
        assert_eq!(stats.processed_new, 2);
        assert_eq!(stats.exact_duplicates, 1);
        assert_eq!(stats.semantic_duplicates, 1);
        assert_eq!(stats.independent_corroborations, 1);
        assert_eq!(stats.tokens_saved, 4500);
        assert_eq!(engine.records("default").len(), 2);
    }
}
