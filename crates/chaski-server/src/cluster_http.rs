//! Raft cluster status, leader election, internal peer-to-peer RPC endpoints
//! (`/admin/v1/cluster/*` and `/internal/raft/*`), and real HTTP [`HttpRaftTransport`].

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::{DefaultBodyLimit, FromRequest, Path, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_log::{
    AppendEntriesRequest, AppendEntriesResponse, LogError, LogResult, MAX_ENTRY_BYTES, NodeId,
    RaftNode, RaftTransport, RequestVoteRequest, RequestVoteResponse,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::RwLock;
use tower::ServiceExt as _;
use tower_http::services::ServeFile;

// The peer routes carry the version of the protocol. Version 1 belonged to the engine before
// openraft: a member that still speaks it gets 404 instead of a body it cannot read.
const RAFT_TOKEN_HEADER: &str = "x-chaski-raft-token";

/// Largest body of a peer append. An entry has at most [`MAX_ENTRY_BYTES`], and base64 and JSON
/// make it longer. With the 2 MB default of axum, a larger entry would stop the cluster for good.
const MAX_APPEND_BODY: usize = MAX_ENTRY_BYTES * 2;

fn raft_shared_secret_from_env() -> Option<String> {
    std::env::var("CHASKI_RAFT_SHARED_SECRET")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

/// Peer RPCs change terms and logs, so they need the shared secret. A cluster without one is
/// accepted only on loopback, where [`check_exposure`] allowed it to start.
fn verify_raft_token(state: &ClusterState, headers: &HeaderMap) -> bool {
    let Some(secret) = state.shared_secret.as_deref() else {
        return state.trust_local_peers;
    };
    let Some(provided) = headers.get(RAFT_TOKEN_HEADER).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let expected_digest = Sha256::digest(secret.as_bytes());
    let provided_digest = Sha256::digest(provided.as_bytes());
    bool::from(expected_digest.as_slice().ct_eq(provided_digest.as_slice()))
}

/// Refuses to start a multi-node cluster whose peer RPCs anyone on the network could call.
pub(crate) fn check_exposure(
    cluster: &ClusterConfig,
    protected: bool,
    http_addr: SocketAddr,
) -> anyhow::Result<()> {
    let secret = cluster.secret();
    anyhow::ensure!(
        secret.as_ref().is_none_or(|s| s.len() >= 32),
        "CHASKI_RAFT_SHARED_SECRET requires at least 32 characters"
    );
    // Peers would otherwise be handed the administrator token.
    anyhow::ensure!(
        secret.is_none() || secret != std::env::var("CHASKI_STREAM_ADMIN_TOKEN").ok(),
        "CHASKI_RAFT_SHARED_SECRET must differ from the administrator token"
    );
    anyhow::ensure!(
        cluster.peers.is_empty()
            || secret.is_some()
            || (!protected && http_addr.ip().is_loopback()),
        "a cluster needs CHASKI_RAFT_SHARED_SECRET unless it is an open development cluster on loopback"
    );
    Ok(())
}

/// Cluster topology configuration for multi-node HTTP Raft deployments.
#[derive(Clone, Serialize, Deserialize)]
pub struct ClusterConfig {
    /// Local Raft node ID (default `1`).
    pub node_id: NodeId,
    /// Map of peer `NodeId -> HTTP base URL` (e.g. `{ 2: "http://127.0.0.1:8082" }`).
    pub peers: BTreeMap<NodeId, String>,
    /// If `true` and `peers` is empty, immediately self-elect on startup.
    pub auto_elect_standalone: bool,
    /// Secret peers must present on `/internal/raft/*`. Defaults to `CHASKI_RAFT_SHARED_SECRET`.
    #[serde(default, skip_serializing)]
    pub shared_secret: Option<String>,
    /// Quorum mode only: run the background driver that heartbeats and elects a leader after a
    /// silence. Set to `false` to elect by hand through `/admin/v1/cluster/elect`.
    #[serde(default = "default_auto_elect")]
    pub auto_elect: bool,
}

const fn default_auto_elect() -> bool {
    true
}

impl std::fmt::Debug for ClusterConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterConfig")
            .field("node_id", &self.node_id)
            .field("peers", &self.peers)
            .field("auto_elect_standalone", &self.auto_elect_standalone)
            .field("auto_elect", &self.auto_elect)
            .field(
                "shared_secret",
                &self.shared_secret.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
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

    /// Reads `CHASKI_CLUSTER_NODE_ID` (default `1`), `CHASKI_CLUSTER_PEERS`
    /// (`2=http://host:port,3=...`) and `CHASKI_CLUSTER_AUTO_ELECT` (quorum mode; `false`, `0` or
    /// `no` disables the election driver). Without peers the node runs standalone.
    ///
    /// # Errors
    /// Returns an error if either variable is malformed.
    pub fn from_env() -> anyhow::Result<Self> {
        let read = |name: &str| std::env::var(name).unwrap_or_default();
        Self::parse(
            &read("CHASKI_CLUSTER_NODE_ID"),
            &read("CHASKI_CLUSTER_PEERS"),
        )
    }

    fn parse(node_id: &str, peers: &str) -> anyhow::Result<Self> {
        let node_id = match node_id.trim() {
            "" => 1,
            id => id
                .parse()
                .map_err(|_| anyhow::anyhow!("invalid CHASKI_CLUSTER_NODE_ID '{id}'"))?,
        };
        let mut urls = BTreeMap::new();
        for entry in peers.split(',').map(str::trim).filter(|e| !e.is_empty()) {
            let peer = entry.split_once('=').and_then(|(id, url)| {
                let url = reqwest::Url::parse(url.trim()).ok()?;
                let usable = matches!(url.scheme(), "http" | "https") && url.has_host();
                let id: NodeId = id.trim().parse().ok()?;
                usable.then(|| (id, url.as_str().trim_end_matches('/').to_owned()))
            });
            // The entry may carry credentials, so the message leaves it out.
            let (id, url) = peer.ok_or_else(|| {
                anyhow::anyhow!("CHASKI_CLUSTER_PEERS needs entries like 2=http://host:port")
            })?;
            // Every node may be given the same list, itself included.
            if id != node_id {
                anyhow::ensure!(
                    urls.insert(id, url).is_none(),
                    "CHASKI_CLUSTER_PEERS lists node {id} twice"
                );
            }
        }
        Ok(Self {
            node_id,
            auto_elect_standalone: urls.is_empty(),
            peers: urls,
            shared_secret: None,
            auto_elect: !std::env::var("CHASKI_CLUSTER_AUTO_ELECT").is_ok_and(|v| {
                matches!(v.trim().to_ascii_lowercase().as_str(), "false" | "0" | "no")
            }),
        })
    }

    /// The configured peer secret, or the one from the environment.
    pub(crate) fn secret(&self) -> Option<String> {
        self.shared_secret
            .clone()
            .or_else(raft_shared_secret_from_env)
    }
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self::standalone()
    }
}

/// Real HTTP/JSON peer-to-peer [`RaftTransport`] calling `/internal/raft/v2/{vote,append}`.
#[derive(Debug)]
pub struct HttpRaftTransport {
    peers: RwLock<HashMap<NodeId, String>>,
    client: reqwest::Client,
    shared_secret: Option<String>,
}

impl HttpRaftTransport {
    /// Creates an [`HttpRaftTransport`] initialized with `peers` (`NodeId -> base_url`).
    #[must_use]
    pub fn new(peers: BTreeMap<NodeId, String>) -> Self {
        Self::with_secret(peers, raft_shared_secret_from_env())
    }

    /// As [`Self::new`], with an explicit peer secret.
    ///
    /// Only connecting has a time limit here. [`RaftNode`] limits each call by its size.
    #[must_use]
    pub fn with_secret(peers: BTreeMap<NodeId, String>, shared_secret: Option<String>) -> Self {
        let client = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(2))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            peers: RwLock::new(peers.into_iter().collect()),
            client,
            shared_secret,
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
        let mut builder = self.client.post(format!("{base}/internal/raft/v2/vote"));
        if let Some(secret) = self.shared_secret.as_deref() {
            builder = builder.header(RAFT_TOKEN_HEADER, secret);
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
        let mut builder = self.client.post(format!("{base}/internal/raft/v2/append"));
        if let Some(secret) = self.shared_secret.as_deref() {
            builder = builder.header(RAFT_TOKEN_HEADER, secret);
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
    shared_secret: Option<String>,
    trust_local_peers: bool,
}

/// Builds the `/admin/v1/cluster/*` and `/internal/raft/*` Axum router.
pub fn build_cluster_router(
    raft: Arc<RaftNode>,
    transport: Option<Arc<HttpRaftTransport>>,
    local_http_url: String,
    shared_secret: Option<String>,
) -> Router {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let state = ClusterState {
        trust_local_peers: transport.is_some(),
        raft,
        transport,
        local_http_url,
        client,
        shared_secret,
    };

    Router::new()
        .route("/admin/v1/cluster/status", get(cluster_status))
        .route("/admin/v1/cluster/elect", post(trigger_election))
        .route("/admin/v1/cluster/snapshot", post(create_snapshot))
        .route(
            "/admin/v1/cluster/snapshots/{name}/{*path}",
            get(snapshot_file),
        )
        .route(
            "/admin/v1/cluster/forward/streams/{ns}/{stream}/events",
            post(forward_publish_to_leader),
        )
        .route("/internal/raft/v2/vote", post(handle_vote))
        .route(
            "/internal/raft/v2/append",
            post(handle_append).layer(DefaultBodyLimit::max(MAX_APPEND_BODY)),
        )
        .with_state(state)
}

async fn forward_publish_to_leader(
    State(state): State<ClusterState>,
    Path((ns, stream)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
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

    let Some(target_url) = events_url(&target_base, &ns, &stream) else {
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": "invalid leader URL" })),
        )
            .into_response();
    };
    // The leader authenticates and authorizes the original caller.
    let mut request = state.client.post(target_url).json(&body);
    for name in [header::AUTHORIZATION.as_str(), "traceparent"] {
        if let Some(value) = headers.get(name) {
            request = request.header(name, value.as_bytes());
        }
    }
    match request.send().await {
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

/// Builds the publish URL with the names escaped, so they cannot select another route.
fn events_url(base: &str, ns: &str, stream: &str) -> Option<reqwest::Url> {
    if [ns, stream].iter().any(|name| matches!(*name, "." | "..")) {
        return None;
    }
    let mut url = reqwest::Url::parse(base).ok()?;
    url.path_segments_mut().ok()?.pop_if_empty().extend([
        "v1",
        "namespaces",
        ns,
        "streams",
        stream,
        "events",
    ]);
    Some(url)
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

/// Writes a snapshot of this member and answers when it is complete.
async fn create_snapshot(State(state): State<ClusterState>) -> Response {
    match state.raft.create_snapshot().await {
        Ok(report) => {
            let manifest = &report.manifest;
            let body = json!({
                "name": report.path.file_name().map(std::ffi::OsStr::to_string_lossy),
                "path": report.path,
                "node_id": manifest.node_id,
                "index": manifest.index,
                "term": manifest.term,
                "files": manifest.files.len(),
                "bytes": manifest.total_bytes(),
                "paused_ms": report.paused.as_secs_f64() * 1000.0,
            });
            (StatusCode::CREATED, Json(body)).into_response()
        }
        Err(e) => {
            let status = match e {
                LogError::InvalidArgument(_) => StatusCode::CONFLICT,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            tracing::warn!(error = %e, "cluster snapshot failed");
            (status, Json(json!({ "error": e.to_string() }))).into_response()
        }
    }
}

/// Sends one file of a snapshot. A `Range` header continues an interrupted transfer.
async fn snapshot_file(
    State(state): State<ClusterState>,
    Path((name, path)): Path<(String, String)>,
    request: axum::extract::Request,
) -> Response {
    let Some(file) = state.raft.snapshot_file(&name, &path) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    // `ServeFile` opens directories as well.
    if !tokio::fs::symlink_metadata(&file)
        .await
        .is_ok_and(|found| found.is_file())
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    match ServeFile::new(file).oneshot(request).await {
        Ok(response) => response.into_response(),
        Err(never) => match never {},
    }
}

async fn handle_vote(
    State(state): State<ClusterState>,
    headers: HeaderMap,
    Json(req): Json<RequestVoteRequest>,
) -> Response {
    if !verify_raft_token(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized internal Raft RPC" })),
        )
            .into_response();
    }
    let resp = state.raft.handle_request_vote(req).await;
    Json(serde_json::to_value(resp).unwrap_or_default()).into_response()
}

async fn handle_append(State(state): State<ClusterState>, request: Request) -> Response {
    if !verify_raft_token(&state, request.headers()) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized internal Raft RPC" })),
        )
            .into_response();
    }
    // The body can be large, so it is read only for a peer that has the secret.
    let req = match Json::<AppendEntriesRequest>::from_request(request, &()).await {
        Ok(Json(req)) => req,
        Err(e) => return e.into_response(),
    };
    let resp = state.raft.handle_append_entries(req).await;
    Json(serde_json::to_value(resp).unwrap_or_default()).into_response()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn cluster_settings_come_from_the_environment_values() {
        let alone = ClusterConfig::parse("", "").unwrap();
        assert!(alone.node_id == 1 && alone.peers.is_empty() && alone.auto_elect_standalone);

        let list = "1=http://a:1, 2=http://b:2/ ,3=https://c";
        let node = ClusterConfig::parse("2", list).unwrap();
        assert!(!node.auto_elect_standalone);
        let peers: Vec<_> = node.peers.into_iter().collect();
        assert_eq!(peers, [(1, "http://a:1".into()), (3, "https://c".into())]);

        for (id, peers) in [
            ("x", ""),
            ("1", "2"),
            ("1", "2="),
            ("1", "2=b:2"),
            ("1", "y=http://b"),
            ("1", "2=http://b,2=http://c"),
        ] {
            assert!(ClusterConfig::parse(id, peers).is_err(), "{id} {peers}");
        }
    }

    #[test]
    fn the_peer_secret_is_never_printed() {
        let mut config = ClusterConfig::standalone();
        config.shared_secret = Some("hidden-value".into());
        let shown = format!("{config:?}{}", serde_json::to_string(&config).unwrap());
        assert!(!shown.contains("hidden-value"), "{shown}");
    }
}
