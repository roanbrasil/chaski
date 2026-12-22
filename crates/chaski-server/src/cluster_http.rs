//! Raft cluster status, leader election, internal peer-to-peer RPC endpoints
//! (`/admin/v1/cluster/*` and `/internal/raft/*`), and real HTTP [`HttpRaftTransport`].

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_auth::SecurityManager;
use chaski_log::{
    AppendEntriesRequest, AppendEntriesResponse, LogError, LogResult, NodeId, RaftNode,
    RaftTransport, RequestVoteRequest, RequestVoteResponse,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::RwLock;

const RAFT_TOKEN_HEADER: &str = "x-chaski-raft-token";

fn raft_shared_secret_from_env() -> Option<String> {
    std::env::var("CHASKI_RAFT_SHARED_SECRET")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn verify_raft_token(expected: Option<&str>, headers: &HeaderMap) -> bool {
    let Some(secret) = expected else {
        return true;
    };
    let Some(provided) = headers.get(RAFT_TOKEN_HEADER).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let expected_digest = Sha256::digest(secret.as_bytes());
    let provided_digest = Sha256::digest(provided.as_bytes());
    bool::from(expected_digest.as_slice().ct_eq(provided_digest.as_slice()))
}

/// Cluster topology configuration for multi-node HTTP Raft deployments.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterConfig {
    /// Local Raft node ID (default `1`).
    pub node_id: NodeId,
    /// Map of peer `NodeId -> HTTP base URL` (e.g. `{ 2: "http://127.0.0.1:8082" }`).
    pub peers: BTreeMap<NodeId, String>,
    /// If `true` and `peers` is empty, immediately self-elect on startup.
    pub auto_elect_standalone: bool,
    /// Optional shared secret required on `/internal/raft/{vote,append}` (`X-Chaski-Raft-Token`).
    /// Falls back to `CHASKI_RAFT_SHARED_SECRET` when `None`.
    #[serde(default)]
    pub shared_secret: Option<String>,
    /// Quorum mode only: run the background driver that heartbeats and elects a leader after a
    /// silence. Set to `false` to elect by hand through `/admin/v1/cluster/elect`.
    #[serde(default = "default_auto_elect")]
    pub auto_elect: bool,
}

const fn default_auto_elect() -> bool {
    true
}

impl ClusterConfig {
    /// Default single-node standalone configuration (node 1, self-elected leader).
    #[must_use]
    pub const fn standalone() -> Self {
        Self {
            node_id: 1,
            peers: BTreeMap::new(),
            auto_elect_standalone: true,
            shared_secret: None,
            auto_elect: true,
        }
    }

    /// Loads cluster configuration from environment variables:
    /// - `CHASKI_CLUSTER_NODE_ID` (default `1`)
    /// - `CHASKI_CLUSTER_PEERS` (comma-separated `id=http://host:port` pairs)
    /// - `CHASKI_RAFT_SHARED_SECRET` (optional internal Raft token)
    /// - `CHASKI_CLUSTER_AUTO_ELECT` (quorum mode; `false`, `0` or `no` disables the election driver)
    ///
    /// # Errors
    /// Returns an error if `CHASKI_CLUSTER_NODE_ID` or `CHASKI_CLUSTER_PEERS` is malformed.
    pub fn from_env() -> anyhow::Result<Self> {
        let node_id = match std::env::var("CHASKI_CLUSTER_NODE_ID") {
            Ok(raw) if !raw.trim().is_empty() => raw
                .trim()
                .parse::<NodeId>()
                .map_err(|_| anyhow::anyhow!("invalid CHASKI_CLUSTER_NODE_ID '{raw}'"))?,
            _ => 1,
        };
        let mut peers = BTreeMap::new();
        if let Ok(raw) = std::env::var("CHASKI_CLUSTER_PEERS") {
            for item in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let Some((id_str, url)) = item.split_once('=') else {
                    anyhow::bail!(
                        "invalid CHASKI_CLUSTER_PEERS entry '{item}' (expected '<node_id>=<http_url>')"
                    );
                };
                let peer_id = id_str.trim().parse::<NodeId>().map_err(|_| {
                    anyhow::anyhow!("invalid peer node ID '{id_str}' in CHASKI_CLUSTER_PEERS")
                })?;
                let url = url.trim().trim_end_matches('/').to_owned();
                if url.is_empty() {
                    anyhow::bail!("empty peer URL for node {peer_id} in CHASKI_CLUSTER_PEERS");
                }
                if peer_id != node_id {
                    peers.insert(peer_id, url);
                }
            }
        }
        let auto_elect_standalone = peers.is_empty();
        Ok(Self {
            node_id,
            peers,
            auto_elect_standalone,
            shared_secret: raft_shared_secret_from_env(),
            auto_elect: !std::env::var("CHASKI_CLUSTER_AUTO_ELECT").is_ok_and(|v| {
                matches!(v.trim().to_ascii_lowercase().as_str(), "false" | "0" | "no")
            }),
        })
    }
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self::standalone()
    }
}

/// Real HTTP/JSON peer-to-peer [`RaftTransport`] calling `/internal/raft/{vote,append}`.
#[derive(Debug)]
pub struct HttpRaftTransport {
    peers: RwLock<HashMap<NodeId, String>>,
    client: reqwest::Client,
    shared_secret: Option<String>,
    bearer_token: Option<String>,
}

impl HttpRaftTransport {
    /// Creates an [`HttpRaftTransport`] initialized with `peers` (`NodeId -> base_url`).
    #[must_use]
    pub fn new(peers: BTreeMap<NodeId, String>) -> Self {
        Self::new_with_auth(peers, raft_shared_secret_from_env(), None)
    }

    /// Creates an [`HttpRaftTransport`] with explicit Raft shared secret and optional
    /// HTTP `Authorization: Bearer` token (for `CHASKI_STREAM_ADMIN_TOKEN` clusters).
    #[must_use]
    pub fn new_with_auth(
        peers: BTreeMap<NodeId, String>,
        shared_secret: Option<String>,
        bearer_token: Option<String>,
    ) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            peers: RwLock::new(peers.into_iter().collect()),
            client,
            shared_secret: shared_secret.or_else(raft_shared_secret_from_env),
            bearer_token,
        }
    }

    /// Registers or updates the HTTP base URL for peer `node_id` (useful when peers bind `:0`).
    pub async fn set_peer(&self, node_id: NodeId, base_url: impl Into<String>) {
        self.peers
            .write()
            .await
            .insert(node_id, base_url.into().trim_end_matches('/').to_owned());
    }

    /// Returns the registered HTTP base URL for `target`, if known.
    pub async fn peer_base_url(&self, target: NodeId) -> Option<String> {
        self.peers.read().await.get(&target).cloned()
    }

    async fn peer_url(&self, target: NodeId) -> LogResult<String> {
        self.peers
            .read()
            .await
            .get(&target)
            .cloned()
            .ok_or_else(|| LogError::Raft(format!("unknown Raft peer {target}")))
    }
}

#[async_trait]
impl RaftTransport for HttpRaftTransport {
    async fn request_vote(
        &self,
        target: NodeId,
        req: RequestVoteRequest,
    ) -> LogResult<RequestVoteResponse> {
        let base = self.peer_url(target).await?;
        let mut builder = self.client.post(format!("{base}/internal/raft/vote"));
        if let Some(secret) = self.shared_secret.as_deref() {
            builder = builder.header(RAFT_TOKEN_HEADER, secret);
        }
        if let Some(token) = self.bearer_token.as_deref() {
            builder = builder.bearer_auth(token);
        }
        let resp = builder.json(&req).send().await.map_err(|e| {
            LogError::Raft(format!("HTTP RequestVote to peer {target} failed: {e}"))
        })?;
        if !resp.status().is_success() {
            return Err(LogError::Raft(format!(
                "HTTP RequestVote to peer {target} returned {}",
                resp.status()
            )));
        }
        resp.json::<RequestVoteResponse>()
            .await
            .map_err(|e| LogError::Raft(format!("decode RequestVoteResponse from {target}: {e}")))
    }

    async fn append_entries(
        &self,
        target: NodeId,
        req: AppendEntriesRequest,
    ) -> LogResult<AppendEntriesResponse> {
        let base = self.peer_url(target).await?;
        let mut builder = self.client.post(format!("{base}/internal/raft/append"));
        if let Some(secret) = self.shared_secret.as_deref() {
            builder = builder.header(RAFT_TOKEN_HEADER, secret);
        }
        if let Some(token) = self.bearer_token.as_deref() {
            builder = builder.bearer_auth(token);
        }
        let resp = builder.json(&req).send().await.map_err(|e| {
            LogError::Raft(format!("HTTP AppendEntries to peer {target} failed: {e}"))
        })?;
        if !resp.status().is_success() {
            return Err(LogError::Raft(format!(
                "HTTP AppendEntries to peer {target} returned {}",
                resp.status()
            )));
        }
        resp.json::<AppendEntriesResponse>()
            .await
            .map_err(|e| LogError::Raft(format!("decode AppendEntriesResponse from {target}: {e}")))
    }
}

#[derive(Clone)]
struct ClusterState {
    raft: Arc<RaftNode>,
    transport: Option<Arc<HttpRaftTransport>>,
    local_http_url: String,
    client: reqwest::Client,
    security: Arc<SecurityManager>,
    shared_secret: Option<String>,
}

/// Builds the `/admin/v1/cluster/*` and `/internal/raft/*` Axum router.
pub fn build_cluster_router(
    raft: Arc<RaftNode>,
    transport: Option<Arc<HttpRaftTransport>>,
    local_http_url: String,
    security: Arc<SecurityManager>,
    shared_secret: Option<String>,
) -> Router {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let state = ClusterState {
        raft,
        transport,
        local_http_url,
        client,
        security,
        shared_secret: shared_secret.or_else(raft_shared_secret_from_env),
    };

    let admin_routes = Router::new()
        .route("/admin/v1/cluster/status", get(cluster_status))
        .route("/admin/v1/cluster/elect", post(trigger_election))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_cluster_admin_when_enforcing,
        ));

    Router::new()
        .merge(admin_routes)
        .route(
            "/admin/v1/cluster/forward/streams/{ns}/{stream}/events",
            post(forward_publish_to_leader),
        )
        .route("/internal/raft/vote", post(handle_vote))
        .route("/internal/raft/append", post(handle_append))
        .with_state(state)
}

async fn require_cluster_admin_when_enforcing(
    State(state): State<ClusterState>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if !state.security.is_enforcing() {
        return next.run(req).await;
    }
    let auth_hdr = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok());
    let mtls_hdr = req
        .headers()
        .get("x-client-cert-subject")
        .and_then(|v| v.to_str().ok());
    match state.security.authenticate(auth_hdr, mtls_hdr).await {
        Ok(principal) if principal.is_admin() => next.run(req).await,
        Ok(principal) => (
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": format!("admin role required for cluster admin endpoints (caller: {})", principal.subject),
                "code": "forbidden"
            })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "error": err.to_string(),
                "code": "unauthorized"
            })),
        )
            .into_response(),
    }
}

fn is_safe_path_segment(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && !s.contains("..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

async fn forward_publish_to_leader(
    State(state): State<ClusterState>,
    Path((ns, stream)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if !is_safe_path_segment(&ns) || !is_safe_path_segment(&stream) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid namespace or stream identifier" })),
        )
            .into_response();
    }
    let auth_hdr = headers.get("authorization").and_then(|v| v.to_str().ok());
    let mtls_hdr = headers
        .get("x-client-cert-subject")
        .and_then(|v| v.to_str().ok());
    if state.security.is_enforcing()
        && let Err(err) = state.security.authenticate(auth_hdr, mtls_hdr).await
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": err.to_string(), "code": "unauthorized" })),
        )
            .into_response();
    }

    let status = state.raft.status().await;
    let Some(leader_id) = status.leader_id else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "no Raft leader currently elected" })),
        )
            .into_response();
    };

    let (target_base, forwarded) = if leader_id == status.node_id {
        (state.local_http_url.clone(), false)
    } else if let Some(transport) = &state.transport
        && let Some(url) = transport.peer_base_url(leader_id).await
    {
        (url, true)
    } else {
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": format!("leader node {leader_id} URL unknown") })),
        )
            .into_response();
    };

    let mut target_url = match reqwest::Url::parse(&target_base) {
        Ok(u) => u,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": format!("invalid leader base URL: {e}") })),
            )
                .into_response();
        }
    };
    if let Ok(mut segs) = target_url.path_segments_mut() {
        segs.extend(["v1", "namespaces", &ns, "streams", &stream, "events"]);
    }
    let mut req_builder = state.client.post(target_url).json(&body);
    if let Some(auth) = auth_hdr {
        req_builder = req_builder.header("authorization", auth);
    }
    match req_builder.send().await {
        Ok(resp) => {
            let code = StatusCode::from_u16(resp.status().as_u16())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let payload = resp.json::<Value>().await.unwrap_or_else(|_| json!({}));
            (
                code,
                [(
                    "x-chaski-forwarded-to-leader",
                    if forwarded {
                        leader_id.to_string()
                    } else {
                        "local".to_owned()
                    },
                )],
                Json(json!({
                    "forwarded": forwarded,
                    "leader_id": leader_id,
                    "result": payload,
                })),
            )
                .into_response()
        }
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": format!("forward to leader {leader_id} failed: {e}") })),
        )
            .into_response(),
    }
}

async fn cluster_status(State(state): State<ClusterState>) -> Json<Value> {
    let status = state.raft.status().await;
    Json(serde_json::to_value(status).unwrap_or_default())
}

async fn trigger_election(State(state): State<ClusterState>) -> Json<Value> {
    let won = state.raft.start_election().await;
    let status = state.raft.status().await;
    Json(json!({
        "elected": won,
        "status": status,
    }))
}

async fn handle_vote(
    State(state): State<ClusterState>,
    headers: HeaderMap,
    Json(req): Json<RequestVoteRequest>,
) -> Response {
    if (state.security.is_enforcing() && state.shared_secret.is_none())
        || !verify_raft_token(state.shared_secret.as_deref(), &headers)
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized internal Raft RPC" })),
        )
            .into_response();
    }
    let resp = state.raft.handle_request_vote(req).await;
    Json(serde_json::to_value(resp).unwrap_or_default()).into_response()
}

async fn handle_append(
    State(state): State<ClusterState>,
    headers: HeaderMap,
    Json(req): Json<AppendEntriesRequest>,
) -> Response {
    if (state.security.is_enforcing() && state.shared_secret.is_none())
        || !verify_raft_token(state.shared_secret.as_deref(), &headers)
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized internal Raft RPC" })),
        )
            .into_response();
    }
    let resp = state.raft.handle_append_entries(req).await;
    Json(serde_json::to_value(resp).unwrap_or_default()).into_response()
}
