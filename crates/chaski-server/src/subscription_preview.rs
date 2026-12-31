//! Side-effect-free subscription simulation. Content matches are never delivery grants.
use axum::http::StatusCode;
use chaski_agents::{AgentRegistry, DEFAULT_VECTOR_DIM, cosine_similarity, hash_embed};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet, VecDeque};
use tokio::sync::Mutex;

// Bump for tokenizer, normalization, scoring or threshold semantics changes.
pub(crate) const MATCHER: &str = "hash-cosine-256-v2";
const _: () = assert!(DEFAULT_VECTOR_DIM == 256);

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Preview {
    pub(crate) namespace: String,
    pub(crate) stream_id: String,
    pub(crate) contract_version: String,
    intent: String,
    attributes: BTreeMap<String, String>,
    subscriptions: Vec<Subscription>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    embeddings: Option<Vectors>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Vectors {
    model: String,
    revision: String,
    query: Vec<f32>,
    interests: BTreeMap<String, Vec<f32>>,
}

impl Preview {
    pub(crate) fn matcher(&self) -> Result<String, StatusCode> {
        let Some(v) = &self.embeddings else {
            return Ok(MATCHER.to_owned());
        };
        let safe = |s: &str| {
            !s.is_empty()
                && s.len() <= 128
                && s.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-/".contains(&c))
        };
        let dim = v.query.len();
        let valid = |a: &[f32]| {
            let norm = a.iter().map(|x| x * x).sum::<f32>();
            a.len() == dim && norm.is_finite() && (0.99..=1.01).contains(&norm)
        };
        if !safe(&v.model)
            || !safe(&v.revision)
            || !(2..=4096).contains(&dim)
            || !valid(&v.query)
            || self.subscriptions.len() > 128
            || self.subscriptions.len() != v.interests.len()
            || self
                .subscriptions
                .iter()
                .map(|s| &s.agent_id)
                .collect::<HashSet<_>>()
                .len()
                != v.interests.len()
            || self
                .subscriptions
                .iter()
                .any(|s| !v.interests.get(&s.agent_id).is_some_and(|a| valid(a)))
        {
            return Err(StatusCode::BAD_REQUEST);
        }
        Ok(format!(
            "external-cosine-v2:{}:{}:{dim}",
            v.model, v.revision
        ))
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Subscription {
    agent_id: String,
    interest: String,
    min_similarity: f32,
    #[serde(default)]
    requires: BTreeMap<String, String>,
}

#[derive(Default)]
pub(crate) struct PreviewCache {
    // Store only digests and indices. Candidate order is part of the digest.
    entries: Mutex<VecDeque<([u8; 32], Vec<usize>)>>,
}

#[derive(Serialize)]
pub(crate) struct Decision {
    dry_run: bool,
    pub(crate) cache_hit: bool,
    pub(crate) candidates: Vec<String>,
}

impl PreviewCache {
    pub(crate) async fn evaluate(
        &self,
        req: Preview,
        registry: &AgentRegistry,
    ) -> Result<Decision, StatusCode> {
        let valid = |v: &str| !v.trim().is_empty() && v.len() <= 2048;
        if !valid(&req.namespace)
            || !valid(&req.stream_id)
            || !valid(&req.contract_version)
            || !valid(&req.intent)
            || req.subscriptions.len() > 128
            || req.subscriptions.iter().any(|s| {
                !valid(&s.agent_id)
                    || !valid(&s.interest)
                    || s.min_similarity <= 0.0
                    || s.min_similarity > 1.0
            })
        {
            return Err(StatusCode::BAD_REQUEST);
        }
        let digest: [u8; 32] = Sha256::digest(
            serde_json::to_vec(&(req.matcher()?, &req)).map_err(|_| StatusCode::BAD_REQUEST)?,
        )
        .into();
        let cached = self
            .entries
            .lock()
            .await
            .iter()
            .find(|(key, _)| key == &digest)
            .map(|(_, hits)| hits.clone());
        let cache_hit = cached.is_some();
        let hits = if let Some(hits) = cached {
            hits
        } else {
            let query = req.embeddings.as_ref().map_or_else(
                || hash_embed(&req.intent, DEFAULT_VECTOR_DIM),
                |v| v.query.clone(),
            );
            let hits: Vec<_> = req
                .subscriptions
                .iter()
                .enumerate()
                .filter(|(_, s)| {
                    s.requires
                        .iter()
                        .all(|(k, v)| req.attributes.get(k) == Some(v))
                })
                .filter(|(_, s)| chaski_core::wording::may_be_about(&req.intent, &s.interest))
                .filter(|(_, s)| {
                    req.embeddings.as_ref().map_or_else(
                        || cosine_similarity(&query, &hash_embed(&s.interest, DEFAULT_VECTOR_DIM)),
                        |v| cosine_similarity(&query, &v.interests[&s.agent_id]),
                    ) >= s.min_similarity
                })
                .map(|(i, _)| i)
                .collect();
            let mut cache = self.entries.lock().await;
            if cache.len() >= 512 {
                cache.pop_front();
            }
            cache.push_back((digest, hits.clone()));
            hits
        };
        let available: HashSet<_> = registry
            .semantic_candidates(&req.namespace)
            .await
            .into_iter()
            .map(|a| a.agent_id)
            .collect();
        let mut candidates: Vec<_> = hits
            .into_iter()
            .map(|i| &req.subscriptions[i].agent_id)
            .filter(|id| available.contains(*id))
            .cloned()
            .collect();
        candidates.sort();
        candidates.dedup();
        Ok(Decision {
            dry_run: true,
            cache_hit,
            candidates,
        })
    }
}
