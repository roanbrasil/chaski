//! Protected semantic fan-out through the existing HTTP publishing boundary.
use crate::subscription_preview::{Preview, PreviewCache};
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::State,
    http::{Request, StatusCode},
    routing::post,
};
use chaski_agents::{AgentRegistry, KvStore};
use chaski_core::Broker;
use chaski_log::FsyncPolicy;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tower::ServiceExt;

#[derive(Clone)]
struct Service {
    publisher: Router,
    broker: Arc<Broker>,
    registry: Arc<AgentRegistry>,
    cache: Arc<PreviewCache>,
    store: Arc<KvStore>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Delivery {
    request: Preview,
    event_id: String,
    event_type: String,
    payload: Value,
    routes: BTreeMap<String, String>,
    tokens: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
struct Plan {
    matcher: String,
    fingerprint: String,
    targets: BTreeMap<String, String>,
    cache_hit: bool,
    receipts: BTreeMap<String, Value>,
}

const BAD: StatusCode = StatusCode::BAD_REQUEST;
const FAILED: StatusCode = StatusCode::INTERNAL_SERVER_ERROR;
const CONFLICT: StatusCode = StatusCode::CONFLICT;

pub(crate) fn router(
    publisher: Router,
    broker: Arc<Broker>,
    registry: Arc<AgentRegistry>,
    store: Arc<KvStore>,
) -> Router {
    Router::new()
        .route("/admin/v1/agents/subscriptions/deliver", post(deliver))
        .with_state(Service {
            publisher,
            broker,
            registry,
            store,
            cache: Arc::default(),
        })
}

fn digest(value: &impl Serialize) -> Result<String, StatusCode> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(value).map_err(|_| BAD)?)
    ))
}

fn safe(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
}

impl Service {
    fn identity(&self, ns: &str, dest: &str) -> Result<String, StatusCode> {
        let meta = self
            .broker
            .stream_metadata(ns, dest)
            .map_err(|_| CONFLICT)?;
        if meta.config.encrypted || !matches!(meta.config.fsync_policy, FsyncPolicy::Always) {
            return Err(CONFLICT);
        }
        Ok(meta.stream_id)
    }

    async fn save(&self, key: &str, plan: &Plan, version: u64) -> Result<u64, StatusCode> {
        let db = self.store.clone();
        let key = key.to_owned();
        let value = serde_json::to_value(plan).map_err(|_| FAILED)?;
        tokio::task::spawn_blocking(move || db.put("delivery", &key, value, Some(version)))
            .await
            .map_err(|_| FAILED)?
            .map(|v| v.version)
            .map_err(|e| match e {
                chaski_agents::AgentError::CasConflict { .. } => CONFLICT,
                _ => FAILED,
            })
    }

    async fn send(
        &self,
        body: &Delivery,
        agent: &str,
        dest: &str,
        key: &str,
    ) -> Result<Value, StatusCode> {
        let token = body.tokens.get(agent).ok_or(StatusCode::FORBIDDEN)?;
        let id = digest(&(key, agent, dest))?;
        let payload = json!({"id":id,"source":"chaski://semantic","type":body.event_type,
            "causation_id":body.event_id,"payload":body.payload});
        let req = Request::post(format!(
            "/v1/namespaces/{}/streams/{dest}/events",
            body.request.namespace
        ))
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(Body::from(payload.to_string()))
        .map_err(|_| BAD)?;
        let response = self
            .publisher
            .clone()
            .oneshot(req)
            .await
            .map_err(|_| FAILED)?;
        if response.status() != StatusCode::ACCEPTED {
            return Err(response.status());
        }
        let bytes = to_bytes(response.into_body(), 16384)
            .await
            .map_err(|_| FAILED)?;
        let receipt: Value = serde_json::from_slice(&bytes).map_err(|_| FAILED)?;
        if receipt["message_id"] != id || receipt["sequence"].as_u64().unwrap_or_default() == 0 {
            return Err(FAILED);
        }
        Ok(receipt)
    }
}

async fn deliver(
    State(service): State<Service>,
    Json(body): Json<Delivery>,
) -> Result<Json<Value>, StatusCode> {
    let req = &body.request;
    if !safe(&req.namespace)
        || body.event_id.trim().is_empty()
        || body.event_type.trim().is_empty()
        || body.routes.len() > 128
        || body
            .routes
            .values()
            .any(|v| !safe(v) || v == &req.stream_id)
        || body.routes.values().collect::<BTreeSet<_>>().len() != body.routes.len()
    {
        return Err(BAD);
    }
    let key = digest(&(&req.namespace, &req.stream_id, &body.event_id))?;
    let matcher = req.matcher()?;
    let fingerprint = digest(&(&matcher, req, &body.event_type, &body.payload, &body.routes))?;
    let existing = service.store.get("delivery", &key).map_err(|_| FAILED)?;
    let (mut plan, mut version) = if let Some(entry) = existing {
        let saved: Plan = serde_json::from_value(entry.value).map_err(|_| FAILED)?;
        if saved.fingerprint != fingerprint || saved.matcher != matcher {
            return Err(CONFLICT);
        }
        (saved, entry.version)
    } else {
        let decision = service
            .cache
            .evaluate(req.clone(), &service.registry)
            .await?;
        let mut targets = BTreeMap::new();
        for agent in decision.candidates {
            let dest = body.routes.get(&agent).ok_or(StatusCode::FORBIDDEN)?;
            let id = service.identity(&req.namespace, dest)?;
            if id == req.stream_id {
                return Err(BAD);
            }
            targets.insert(agent, id);
        }
        let plan = Plan {
            matcher,
            fingerprint,
            targets,
            cache_hit: decision.cache_hit,
            receipts: BTreeMap::new(),
        };
        let version = service.save(&key, &plan, 0).await?;
        (plan, version)
    };
    for (agent, id) in &plan.targets {
        if plan.receipts.contains_key(agent) {
            continue;
        }
        let dest = body.routes.get(agent).ok_or(CONFLICT)?;
        if &service.identity(&req.namespace, dest)? != id {
            return Err(CONFLICT);
        }
        let receipt = service.send(&body, agent, dest, &key).await?;
        plan.receipts.insert(agent.clone(), receipt);
        version = service.save(&key, &plan, version).await?;
    }
    Ok(Json(
        json!({"decision_id":key,"contract_version":req.contract_version,"decision":plan}),
    ))
}
