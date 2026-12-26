//! A quorum cluster starts again from one snapshot with its data and its control plane.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use chaski_log::RaftRole;
use chaski_server::{
    ClusterConfig, RunningServer, ServerConfig, restore_cluster_snapshot, spawn_quorum_server,
    verify_cluster_snapshot,
};
use reqwest::Method;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

fn member(id: u64) -> ClusterConfig {
    ClusterConfig {
        node_id: id,
        peers: (1..=3)
            .filter(|p| *p != id)
            .map(|p| (p, String::new()))
            .collect::<BTreeMap<_, _>>(),
        auto_elect_standalone: false,
        auto_elect: true,
        shared_secret: Some("cluster-snapshot-test-secret-2026".to_owned()),
    }
}

struct Cluster {
    servers: Vec<RunningServer>,
    stop: Vec<oneshot::Sender<()>>,
    http: reqwest::Client,
}

impl Cluster {
    async fn start(root: &Path) -> Self {
        let (mut servers, mut stop) = (Vec::new(), Vec::new());
        for id in 1..=3 {
            let (tx, rx) = oneshot::channel::<()>();
            let config = ServerConfig {
                data_dir: root.join(id.to_string()),
                grpc_addr: "127.0.0.1:0".parse().unwrap(),
                http_addr: "127.0.0.1:0".parse().unwrap(),
            };
            let server = spawn_quorum_server(config, member(id), async move {
                let _ = rx.await;
            });
            servers.push(server.await.unwrap());
            stop.push(tx);
        }
        for server in &servers {
            for (peer, id) in servers.iter().zip(1..) {
                let transport = server.raft_transport.as_ref().unwrap();
                let url = format!("http://{}", peer.http_addr);
                transport.set_peer(id, url).await;
            }
        }
        Self {
            servers,
            stop,
            http: reqwest::Client::new(),
        }
    }

    async fn leader(&self) -> usize {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            for (i, server) in self.servers.iter().enumerate() {
                if server.raft_node.status().await.role == RaftRole::Leader {
                    return i;
                }
            }
            assert!(Instant::now() < deadline, "no leader");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn call(
        &self,
        at: usize,
        token: &str,
        method: Method,
        path: &str,
        body: &Value,
    ) -> (u16, Value) {
        let url = format!("http://{}{path}", self.servers[at].http_addr);
        let mut request = self.http.request(method, url).bearer_auth(token);
        if !body.is_null() {
            request = request.json(body);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    /// Calls the leader, following it while the cluster settles.
    async fn lead(&self, token: &str, method: Method, path: &str, body: &Value) -> (u16, Value) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let at = self.leader().await;
            let answer = self.call(at, token, method.clone(), path, body).await;
            if answer.0 != 503 || Instant::now() >= deadline {
                return answer;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn stop(self) {
        for tx in self.stop {
            let _ = tx.send(());
        }
        for server in self.servers {
            let _ = server.handle.await;
        }
    }
}

fn holds(file: &Path, text: &str) -> bool {
    let bytes = std::fs::read(file).unwrap();
    bytes.windows(text.len()).any(|w| w == text.as_bytes())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_restarts_from_a_snapshot_with_data_and_control_plane() {
    let root = tempdir().unwrap();
    let old = Cluster::start(root.path()).await;
    let keys = "/admin/v1/auth/keys";
    let key = |subject: &str, kind: &str, role: &str| json!({ "subject": subject, "kind": kind, "namespaces": ["*"], "roles": [role] });
    let (status, body) = old
        .lead("", Method::POST, keys, &key("human:root", "human", "admin"))
        .await;
    assert_eq!(status, 201, "{body}");
    let admin = body["token"].as_str().unwrap().to_owned();
    let (status, body) = old
        .lead("", Method::POST, keys, &key("agent:red", "agent", "agent"))
        .await;
    assert_eq!(status, 201, "{body}");
    let agent = body["token"].as_str().unwrap().to_owned();

    let schema = json!({
        "type": "object",
        "properties": { "email": { "type": "string", "pii": true } }
    });
    let action =
        json!({ "action_id": "refund-1", "tool": "payments.refund", "lease_seconds": 6000 });
    let events = "/v1/namespaces/default/streams/customers/events";
    let orders = "/v1/namespaces/default/streams/orders/events";
    let changes = [
        (
            Method::POST,
            "/subjects/customers-value/versions",
            json!({ "schemaType": "JSON", "schema": schema.to_string() }),
        ),
        (
            Method::POST,
            "/admin/v1/streams",
            json!({ "namespace": "default", "name": "customers", "partitions": 2, "schemaless": false }),
        ),
        (
            Method::POST,
            "/admin/v1/streams",
            json!({ "namespace": "default", "name": "orders", "partitions": 2, "schemaless": true }),
        ),
        (
            Method::POST,
            orders,
            json!({ "id": "o1", "event_type": "t", "partition_key": "ana", "payload": { "total": 5 } }),
        ),
        (
            Method::PUT,
            "/admin/v1/kv/default/plan",
            json!({ "value": { "step": 7 } }),
        ),
        (
            Method::POST,
            "/admin/v1/webhooks",
            json!({ "id": "push", "source_stream": "orders", "target_url": "https://example.com/hook", "signing_secret": "s1" }),
        ),
        (Method::POST, "/admin/v1/actions/default", action.clone()),
        (
            Method::POST,
            "/admin/v1/auth/enforce",
            json!({ "enforce": true }),
        ),
        (
            Method::POST,
            events,
            json!({ "id": "e1", "event_type": "t", "partition_key": "ana", "payload": { "email": "ana@example.com" } }),
        ),
    ];
    for (method, path, change) in &changes {
        let (status, body) = old.lead(&admin, method.clone(), path, change).await;
        assert!((200..300).contains(&status), "{path}: {status} {body}");
    }

    // Any member writes a snapshot, for an administrator only.
    let leader = old.leader().await;
    old.servers[leader].raft_node.heartbeat().await.unwrap();
    let snapshot = "/admin/v1/cluster/snapshot";
    let refused = old.call(leader, &agent, Method::POST, snapshot, &Value::Null);
    assert_eq!(refused.await.0, 403);
    let refused = old.call(leader, "", Method::POST, snapshot, &Value::Null);
    assert_eq!(refused.await.0, 401);
    let (status, report) = old
        .call(leader, &admin, Method::POST, snapshot, &Value::Null)
        .await;
    assert_eq!(status, 201, "{report}");
    let package = Path::new(report["path"].as_str().unwrap());
    let manifest = verify_cluster_snapshot(package).unwrap();
    assert_eq!(report["index"], manifest.index);

    // The data key stays where crypto shredding can destroy it.
    let data = root.path().join((leader + 1).to_string());
    assert!(holds(
        &data.join("quorum-server-v1/security.redb"),
        "privacy.subject"
    ));
    for file in &manifest.files {
        assert!(!holds(&package.join(&file.path), "privacy."), "{file:?}");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = package.metadata().unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0);
    }
    // Later changes are not part of it.
    let (status, _) = old
        .lead(
            &admin,
            Method::PUT,
            "/admin/v1/kv/default/late",
            &json!({ "value": 1 }),
        )
        .await;
    assert!(status < 300);

    let fresh = tempdir().unwrap();
    for id in 1..=3 {
        let data = fresh.path().join(id.to_string());
        restore_cluster_snapshot(package, &data, &member(id)).unwrap();
        assert!(restore_cluster_snapshot(package, &data, &member(id)).is_err());
    }
    old.stop().await;

    let new = Cluster::start(fresh.path()).await;
    new.leader().await;
    for at in 0..3 {
        let get = |path: &'static str| new.call(at, &admin, Method::GET, path, &Value::Null);
        assert_eq!(get(keys).await.0, 200);
        assert_eq!(
            new.call(at, &agent, Method::GET, keys, &Value::Null)
                .await
                .0,
            403
        );
        assert_eq!(
            get("/admin/v1/kv/default/plan").await.1["value"]["step"],
            json!(7)
        );
        assert_eq!(get("/admin/v1/kv/default/late").await.0, 404);
        assert_eq!(
            get("/subjects/customers-value/versions").await.1,
            json!([1])
        );
        let hooks = get("/admin/v1/webhooks").await.1.to_string();
        assert!(hooks.contains("example.com/hook"), "{hooks}");
        let read = get(events).await.1;
        assert_eq!(read["events"].as_array().map(Vec::len), Some(1), "{read}");
    }
    // Handed out before the snapshot, so it is not handed out again.
    let (_, again) = new
        .lead(&admin, Method::POST, "/admin/v1/actions/default", &action)
        .await;
    assert_eq!(again["decision"], "wait", "{again}");
    // A generated key for personal data is not in the package, so new personal data waits for the
    // operator's master key instead of being stored under another one.
    let personal = json!({ "id": "e2", "event_type": "t", "partition_key": "ana", "payload": { "email": "b@example.com" } });
    let (status, body) = new.lead(&admin, Method::POST, events, &personal).await;
    assert!(status >= 400 && body["privacy"] == "blocked", "{body}");
    // The same event again is known, and the control plane accepts changes.
    let (status, body) = new.lead(&admin, Method::POST, orders, &changes[3].2).await;
    assert!(
        status < 300 && body["deduplicated"] == json!(true),
        "{body}"
    );
    let (status, body) = new
        .lead(
            &admin,
            Method::POST,
            keys,
            &key("agent:new", "agent", "agent"),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    new.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_standalone_broker_has_no_cluster_snapshot() {
    let dir = tempdir().unwrap();
    let config = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (_tx, rx) = oneshot::channel::<()>();
    let server = chaski_server::spawn_server(config, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    let url = format!("http://{}/admin/v1/cluster/snapshot", server.http_addr);
    let answer = reqwest::Client::new().post(url).send().await.unwrap();
    assert_eq!(answer.status().as_u16(), 500);
    assert!(answer.text().await.unwrap().contains("no broker state"));
}
