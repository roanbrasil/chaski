//! E2E tests for Native Outbound Webhook Push Subscriptions (`#128`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use chaski_gateway_mcp::verify_webhook_signature;
use chaski_proto::v1::CloudEventEnvelope;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::Mutex;

type ReceivedHooks = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

#[tokio::test]
async fn outbound_webhook_delivers_signed_events_and_tracks_telemetry() {
    let secret = "super-secret-webhook-key";
    let received: ReceivedHooks = Arc::new(Mutex::new(Vec::new()));
    let rec_clone = Arc::clone(&received);

    // Spin up a real local HTTP receiver to verify push delivery + HMAC signature.
    let receiver_app = Router::new().route(
        "/hook",
        post(move |headers: HeaderMap, body: Bytes| {
            let rec = Arc::clone(&rec_clone);
            async move {
                let sig = headers
                    .get("x-chaski-signature-256")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_owned();
                rec.lock().await.push((sig, body.to_vec()));
                StatusCode::OK
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook_addr = listener.local_addr().unwrap();
    let receiver_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, receiver_app).await;
    });

    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let srv = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    let base = format!("http://{}", srv.http_addr);
    let client = reqwest::Client::new();

    // Create stream + outbound webhook subscription filtered to `order.*`
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/streams"))
            .json(&serde_json::json!({ "name": "commerce" }))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );

    // By default, SSRF egress firewall blocks cloud metadata & loopback targets.
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/webhooks"))
            .json(&serde_json::json!({
                "source_stream": "commerce",
                "target_url": "http://169.254.169.254/latest/meta-data/"
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/webhooks"))
            .json(&serde_json::json!({
                "source_stream": "commerce",
                "target_url": format!("http://{hook_addr}/hook")
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    // Explicitly allowlist local loopback for this E2E test via the egress policy API.
    assert_eq!(
        client
            .put(format!("{base}/admin/v1/auth/egress"))
            .json(&serde_json::json!({
                "enabled": true,
                "allow_private_ips": false,
                "require_https": false,
                "allowed_hosts": ["127.0.0.1"]
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let wh: serde_json::Value = client
        .post(format!("{base}/admin/v1/webhooks"))
        .json(&serde_json::json!({
            "id": "wh-orders",
            "namespace": "default",
            "source_stream": "commerce",
            "target_url": format!("http://{hook_addr}/hook"),
            "event_type_filter": "order.*",
            "signing_secret": secret,
            "max_retries": 2
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(wh["signed"], true);

    // Publish matching event (`order.paid`) and non-matching event (`user.login`)
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/commerce/events"
            ))
            .json(&serde_json::json!({
                "id": "evt-1",
                "type": "order.paid",
                "payload": { "order_id": "ORD-99", "total": 149.90 }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        202
    );
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/commerce/events"
            ))
            .json(&serde_json::json!({
                "id": "evt-2",
                "type": "user.login",
                "payload": { "user": "alice" }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        202
    );

    // The delivery follows the publication. The counter comes after the answer of the receiver.
    until("the delivery", async || {
        hook(&client, &base).await["delivered_count"] == 1
    })
    .await;

    // Verify receiver got exactly 1 signed event with valid HMAC-SHA256 signature.
    let items = received.lock().await;
    assert_eq!(items.len(), 1);
    let (sig, raw_body) = &items[0];
    assert!(verify_webhook_signature(secret, sig, raw_body));
    let parsed: serde_json::Value = serde_json::from_slice(raw_body).unwrap();
    assert_eq!(parsed["type"], "order.paid");
    assert_eq!(parsed["payload"]["order_id"], "ORD-99");
    drop(items);

    // Verify telemetry in GET /admin/v1/webhooks
    let list: serde_json::Value = client
        .get(format!("{base}/admin/v1/webhooks"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list["webhooks"][0]["delivered_count"], 1);
    assert_eq!(list["webhooks"][0]["failed_count"], 0);
    assert_eq!(list["webhooks"][0]["last_status"], 200);

    // Delete webhook cleanly
    assert_eq!(
        client
            .delete(format!("{base}/admin/v1/webhooks/wh-orders"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    receiver_handle.abort();
    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}

/// Waits until `done`, for at most 30 seconds.
async fn until(what: &str, done: impl AsyncFn() -> bool) {
    for _ in 0..600 {
        if done().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no result in time: {what}");
}

async fn hook(client: &reqwest::Client, base: &str) -> Value {
    let url = format!("{base}/admin/v1/webhooks");
    let list: Value = client.get(url).send().await.unwrap().json().await.unwrap();
    list["webhooks"][0].clone()
}

/// A receiver that answers with `answers(event ID)` and keeps the IDs that it accepted.
struct Receiver {
    url: String,
    accepted: Arc<std::sync::Mutex<Vec<String>>>,
}

impl Receiver {
    async fn start(answers: impl Fn(&str) -> u16 + Clone + Send + Sync + 'static) -> Self {
        let accepted = Arc::new(std::sync::Mutex::new(Vec::new()));
        let kept = Arc::clone(&accepted);
        let app = Router::new().route(
            "/hook",
            post(move |headers: HeaderMap| async move {
                let id = headers["x-chaski-event-id"].to_str().unwrap().to_owned();
                let status = StatusCode::from_u16(answers(&id)).unwrap();
                if status.is_success() {
                    kept.lock().unwrap().push(id);
                }
                status
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/hook", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self { url, accepted }
    }

    fn accepted(&self) -> Vec<String> {
        self.accepted.lock().unwrap().clone()
    }
}

struct Node {
    base: String,
    client: reqwest::Client,
    stop: tokio::sync::oneshot::Sender<()>,
    server: chaski_server::RunningServer,
}

impl Node {
    async fn start(dir: &Path) -> Self {
        let cfg = ServerConfig {
            data_dir: dir.to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        };
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = spawn_server(cfg, async move {
            let _ = stopped.await;
        })
        .await
        .unwrap();
        Self {
            base: format!("http://{}", server.http_addr),
            client: reqwest::Client::new(),
            stop,
            server,
        }
    }

    async fn stop(self) {
        let _ = self.stop.send(());
        self.server.handle.await.unwrap().unwrap();
    }

    async fn send(&self, method: reqwest::Method, path: &str, body: Value) {
        let url = format!("{}{path}", self.base);
        let sent = self.client.request(method, url).json(&body).send().await;
        let sent = sent.unwrap();
        assert!(sent.status().is_success(), "{path}: {}", sent.status());
    }

    /// Creates the stream `orders` with one partition, and a webhook for it.
    async fn webhook(&self, url: &str) {
        let policy = json!({ "enabled": true, "allow_private_ips": false,
            "require_https": false, "allowed_hosts": ["127.0.0.1"] });
        self.send(reqwest::Method::PUT, "/admin/v1/auth/egress", policy)
            .await;
        let stream = json!({ "name": "orders", "partitions": 1 });
        self.send(reqwest::Method::POST, "/admin/v1/streams", stream)
            .await;
        let hook = json!({ "id": "hook", "source_stream": "orders", "target_url": url,
            "max_retries": 1 });
        self.send(reqwest::Method::POST, "/admin/v1/webhooks", hook)
            .await;
    }

    async fn publish(&self, id: &str, key: &str) {
        let event = json!({ "id": id, "type": "order.paid", "partition_key": key, "payload": {} });
        let path = "/v1/namespaces/default/streams/orders/events";
        self.send(reqwest::Method::POST, path, event).await;
    }

    async fn hook(&self) -> Value {
        hook(&self.client, &self.base).await
    }
}

#[tokio::test]
async fn a_target_that_is_down_gets_every_event_later_also_after_a_restart() {
    let up = Arc::new(AtomicBool::new(false));
    let is_up = Arc::clone(&up);
    let receiver = Receiver::start(move |_| {
        if is_up.load(Ordering::SeqCst) {
            200
        } else {
            503
        }
    })
    .await;
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.webhook(&receiver.url).await;
    for n in 0..5 {
        node.publish(&format!("before-{n}"), "one").await;
    }
    until("the reason", async || {
        node.hook().await["last_error"]
            .as_str()
            .is_some_and(|why| why.contains("503"))
    })
    .await;
    node.stop().await;

    let node = Node::start(dir.path()).await;
    node.publish("after", "one").await;
    assert_eq!(receiver.accepted(), Vec::<String>::new());
    up.store(true, Ordering::SeqCst);
    until("all events", async || receiver.accepted().len() >= 6).await;
    let expected = [
        "before-0", "before-1", "before-2", "before-3", "before-4", "after",
    ];
    assert_eq!(receiver.accepted(), expected);
    until("the end of the failure", async || {
        node.hook().await["last_error"].is_null()
    })
    .await;
    assert_eq!(node.hook().await["failed_count"], 0);
    node.stop().await;
}

#[tokio::test]
async fn a_refused_event_goes_to_the_dead_letters_and_the_others_arrive_once() {
    let receiver = Receiver::start(|id| if id == "bad" { 400 } else { 200 }).await;
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.webhook(&receiver.url).await;
    // One batch, as a gRPC client sends it.
    let events = ["a", "bad", "b", "c", "d"].map(|id| CloudEventEnvelope {
        id: id.to_owned(),
        event_type: "order.paid".to_owned(),
        partition_key: id.to_owned(),
        payload: "{}".into(),
        ..Default::default()
    });
    let broker = &node.server.broker;
    let stored = broker
        .publish_batch("default", "orders", events.to_vec())
        .await;
    assert_eq!(stored.confirmed.len(), 5);

    until("the refusal", async || {
        let hook = node.hook().await;
        hook["failed_count"] == 1 && hook["delivered_count"] == 4
    })
    .await;
    let mut accepted = receiver.accepted();
    accepted.sort();
    assert_eq!(accepted, ["a", "b", "c", "d"]);
    let dead = format!(
        "{}/v1/namespaces/default/streams/orders.dlq/events",
        node.base
    );
    let dead = node.client.get(dead).send().await.unwrap();
    let dead = dead.text().await.unwrap();
    assert!(
        dead.contains("webhook:hook") && dead.contains("400"),
        "{dead}"
    );
    node.stop().await;
}

#[tokio::test]
async fn events_behind_a_waiting_one_are_not_sent_twice() {
    let ready = Arc::new(AtomicBool::new(false));
    let is_ready = Arc::clone(&ready);
    let receiver = Receiver::start(move |id| {
        if id == "slow" && !is_ready.load(Ordering::SeqCst) {
            500
        } else {
            200
        }
    })
    .await;
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.webhook(&receiver.url).await;
    node.publish("slow", "a").await;
    node.publish("same-key", "a").await;
    node.publish("other-key", "b").await;
    until("the other key", async || !receiver.accepted().is_empty()).await;
    // A few more attempts for the event that waits.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(receiver.accepted(), ["other-key"]);
    ready.store(true, Ordering::SeqCst);
    until("the rest", async || {
        node.hook().await["delivered_count"] == 3
    })
    .await;
    assert_eq!(receiver.accepted(), ["other-key", "slow", "same-key"]);
    node.stop().await;
}

#[tokio::test]
async fn egress_firewall_check_and_policy_api() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let srv = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    let base = format!("http://{}", srv.http_addr);
    let client = reqwest::Client::new();

    let policy: serde_json::Value = client
        .get(format!("{base}/admin/v1/auth/egress"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(policy["enabled"], true);
    assert_eq!(policy["allow_private_ips"], false);

    let blocked: serde_json::Value = client
        .post(format!("{base}/admin/v1/auth/egress/check"))
        .json(&serde_json::json!({ "url": "http://169.254.169.254/latest/meta-data/" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(blocked["allowed"], false);

    let allowed: serde_json::Value = client
        .post(format!("{base}/admin/v1/auth/egress/check"))
        .json(&serde_json::json!({ "url": "https://1.1.1.1/hook" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(allowed["allowed"], true);

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
