//! Consumer groups over HTTP: a delivery is acknowledged or refused where it was received.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use chaski_log::StreamConfig;
use chaski_server::{RunningServer, ServerConfig, spawn_server};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

const PATH: &str = "/v1/namespaces/default/streams/jobs";
const WAIT: Duration = Duration::from_secs(60);

struct Node {
    running: RunningServer,
    http: reqwest::Client,
    _dir: TempDir,
}

impl Node {
    /// Starts a broker whose stream `jobs` gives up after two attempts of `visible_ms`.
    async fn start(visible_ms: u64) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let config = ServerConfig {
            data_dir: dir.path().to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        };
        let running = spawn_server(config, std::future::pending()).await.unwrap();
        let mut stream = StreamConfig::new("default", "jobs");
        stream.schemaless = true;
        stream.visibility_timeout_ms = visible_ms;
        stream.max_deliveries = 2;
        running.broker.create_stream(stream).unwrap();
        Self {
            running,
            http: reqwest::Client::new(),
            _dir: dir,
        }
    }

    async fn post(&self, path: &str, token: &str, body: Value) -> (u16, Value) {
        let url = format!("http://{}{path}", self.running.http_addr);
        let mut request = self.http.post(url).json(&body);
        if !token.is_empty() {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    async fn publish(&self, id: &str, token: &str) {
        let event = json!({ "id": id, "type": "t", "payload": {} });
        let (status, body) = self.post(&format!("{PATH}/events"), token, event).await;
        assert_eq!(status, 202, "{body}");
    }

    async fn key(&self, by: &str, subject: &str, namespace: &str, role: &str) -> String {
        let key = json!({ "subject": subject, "kind": subject.split(':').next(),
            "namespaces": [namespace], "roles": [role] });
        let (status, body) = self.post("/admin/v1/auth/keys", by, key).await;
        assert_eq!(status, 201, "{body}");
        body["token"].as_str().unwrap().to_owned()
    }

    async fn dead_letters(&self) -> usize {
        let events = self
            .running
            .broker
            .read_events("default", "jobs.dlq", 1, 10);
        events.await.map_or(0, |events| events.len())
    }
}

/// Reads the next delivery of a server-sent event stream.
async fn next_sse(response: &mut reqwest::Response, buffer: &mut String) -> Value {
    timeout(WAIT, async {
        loop {
            if let Some(end) = buffer.find("\n\n") {
                let event: String = buffer.drain(..end + 2).collect();
                if let Some(data) = event.lines().find_map(|l| l.strip_prefix("data:")) {
                    return serde_json::from_str(data.trim()).unwrap();
                }
                continue;
            }
            let chunk = response.chunk().await.unwrap().expect("the stream ended");
            buffer.push_str(std::str::from_utf8(&chunk).unwrap());
        }
    })
    .await
    .expect("no delivery")
}

#[tokio::test]
async fn an_sse_consumer_acknowledges_and_refuses_over_http() {
    let node = Node::start(2_000).await;
    let url = format!("http://{}{PATH}/subscribe?group=g", node.running.http_addr);
    let mut deliveries = node.http.get(url).send().await.unwrap();
    let mut buffer = String::new();
    let answer = async |action: &str, delivery: &Value, group: &str| {
        let body = json!({ "group": group, "delivery_id": delivery["delivery_id"] });
        node.post(&format!("{PATH}/{action}"), "", body).await
    };

    node.publish("done", "").await;
    let done = next_sse(&mut deliveries, &mut buffer).await;
    assert_eq!(done["id"], "done");
    assert_eq!(answer("ack", &done, "").await.0, 400);
    let another_group = answer("ack", &done, "other").await;
    assert_eq!(another_group, (200, json!({ "acknowledged": false })));
    assert_eq!(
        answer("ack", &done, "g").await,
        (200, json!({ "acknowledged": true }))
    );
    assert_eq!(
        answer("ack", &done, "g").await,
        (200, json!({ "acknowledged": false }))
    );
    assert_eq!(answer("nack", &done, "g").await.0, 404);
    // Well past the time for another attempt.
    tokio::time::sleep(Duration::from_millis(3_000)).await;

    // The next delivery is the new event, not another attempt of the acknowledged one.
    node.publish("refused", "").await;
    let first = next_sse(&mut deliveries, &mut buffer).await;
    assert_eq!(
        (&first["id"], &first["delivery_attempt"]),
        (&json!("refused"), &json!(1))
    );
    let (status, body) = answer("nack", &first, "g").await;
    assert_eq!((status, &body["requeued"]), (200, &json!(true)));
    let second = next_sse(&mut deliveries, &mut buffer).await;
    assert_eq!(
        (&second["id"], &second["delivery_attempt"]),
        (&json!("refused"), &json!(2))
    );
    // The first attempt is outdated.
    assert_eq!(answer("ack", &first, "g").await.1["acknowledged"], false);
    assert_eq!(node.dead_letters().await, 0);
    let (_, body) = answer("nack", &second, "g").await;
    assert_eq!(body, json!({ "requeued": false, "dead_lettered": true }));
    assert_eq!(node.dead_letters().await, 1);
}

#[tokio::test]
async fn a_websocket_consumer_answers_on_the_same_connection() {
    let node = Node::start(60_000).await;
    let admin = node.key("", "admin:root", "*", "admin").await;
    let (status, _) = node
        .post("/admin/v1/auth/enforce", &admin, json!({ "enforce": true }))
        .await;
    assert_eq!(status, 200);
    let consumer = node.key(&admin, "agent:worker", "default", "agent").await;
    let stranger = node.key(&admin, "agent:other", "elsewhere", "agent").await;

    let url = format!("ws://{}/ws{PATH}/subscribe?group=g", node.running.http_addr);
    let mut request = url.into_client_request().unwrap();
    let bearer = format!("Bearer {consumer}").parse().unwrap();
    request.headers_mut().insert("authorization", bearer);
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();

    // More events than the subscription hands out without an answer.
    for i in 0..150 {
        node.publish(&format!("e{i}"), &admin).await;
    }
    let (mut acknowledged, mut seen) = (0, Vec::new());
    let started = std::time::Instant::now();
    let done = timeout(WAIT, async {
        while acknowledged < 150 {
            let Message::Text(text) = socket.next().await.unwrap().unwrap() else {
                continue;
            };
            let message: Value = serde_json::from_str(&text).unwrap();
            if message.get("ack").is_some() {
                acknowledged += usize::from(message["acknowledged"] == true);
                continue;
            }
            seen.push(message["id"].as_str().unwrap().to_owned());
            let id = &message["delivery_id"];
            if seen.len() == 1 {
                // A caller without access to the stream cannot answer for the group.
                let body = json!({ "group": "g", "delivery_id": id });
                let path = format!("{PATH}/ack");
                assert_eq!(node.post(&path, &stranger, body.clone()).await.0, 403);
                assert_eq!(node.post(&path, "", body).await.0, 401);
            }
            let ack = json!({ "ack": id }).to_string();
            socket.send(Message::text(ack)).await.unwrap();
        }
    })
    .await;
    let pending = node
        .running
        .broker
        .get_consumer_group("default", "jobs", "g");
    assert!(
        done.is_ok(),
        "{acknowledged} acknowledged of {} received in {:?}: {pending:?}",
        seen.len(),
        started.elapsed()
    );
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 150);

    let mut ask = async |message: &str| -> Value {
        socket.send(Message::text(message)).await.unwrap();
        let reply = timeout(WAIT, socket.next()).await.unwrap();
        serde_json::from_str(reply.unwrap().unwrap().to_text().unwrap()).unwrap()
    };
    let unknown = ask(r#"{"ack": "unknown"}"#).await;
    assert_eq!(unknown, json!({ "ack": "unknown", "acknowledged": false }));
    let unknown = ask(r#"{"nack": "unknown"}"#).await;
    assert_eq!(
        (&unknown["nack"], &unknown["status"]),
        (&json!("unknown"), &json!(404))
    );
    assert_eq!(ask("hello").await["status"], 400);
    assert_eq!(node.dead_letters().await, 0);
}
