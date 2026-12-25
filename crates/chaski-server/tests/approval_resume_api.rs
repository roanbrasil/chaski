//! An approved tool call takes effect once, and only with the arguments that were approved.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;
use std::time::Duration;

use chaski_log::StreamConfig;
use chaski_server::{RunningServer, ServerConfig, spawn_server};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

const NOTHING: [u64; 0] = [];

struct Node {
    server: RunningServer,
    stop: oneshot::Sender<()>,
    base: String,
}

impl Node {
    async fn start(dir: &Path) -> Self {
        let cfg = ServerConfig {
            data_dir: dir.to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        };
        let (stop, rx) = oneshot::channel::<()>();
        let server = spawn_server(cfg, async move { rx.await.unwrap_or(()) })
            .await
            .unwrap();
        let base = format!("http://{}", server.http_addr);
        Self { server, stop, base }
    }

    async fn stop(self) {
        let _ = self.stop.send(());
        self.server.stopped(Duration::from_secs(30)).await.unwrap();
    }

    async fn post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        let response = Client::new()
            .post(format!("{}{path}", self.base))
            .header("x-chaski-agent-id", "agent:billing")
            .json(&body)
            .send()
            .await
            .unwrap();
        (response.status(), response.json().await.unwrap_or_default())
    }

    /// Asks for a payout. Returns the approval it waits for, or `None` if it ran.
    async fn pay(&self, amount: u32) -> Option<String> {
        let (_, body) = self
            .post(
                "/mcp",
                json!({
                    "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                    "params": { "name": "chaski_publish", "arguments": {
                        "stream": "payouts", "event_type": "payout.sent",
                        "payload": { "amount": amount }, "amount_usd": amount
                    }}
                }),
            )
            .await;
        assert!(body["error"].is_null(), "{body}");
        let result = &body["result"];
        if result["status"] == "hitl_approval_required" {
            return Some(result["approval_id"].as_str().unwrap().to_owned());
        }
        assert_ne!(result["isError"], true, "{body}");
        None
    }

    async fn decide(&self, approval: &str, granted: bool) -> (StatusCode, Value) {
        let path = format!("/admin/v1/approvals/{approval}/resolve");
        self.post(&path, json!({ "granted": granted })).await
    }

    /// Amounts of the payouts that took effect.
    async fn paid(&self) -> Vec<u64> {
        let events = self.server.broker.read_events("default", "payouts", 1, 100);
        let events = events.await.unwrap().into_iter();
        let amount =
            |payload: &[u8]| serde_json::from_slice::<Value>(payload).unwrap()["amount"].as_u64();
        events
            .map(|e| amount(&e.event.unwrap().payload).unwrap())
            .collect()
    }
}

#[tokio::test]
async fn an_approved_call_takes_effect_once_with_the_approved_arguments() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    let mut stream = StreamConfig::new("default", "payouts");
    stream.schemaless = true;
    node.server.broker.create_stream(stream).unwrap();
    let policy = json!({
        "id": "payouts", "agent_pattern": "agent:billing", "allowed_tools": ["chaski_publish"],
        "hitl_cost_threshold_usd": 500.0
    });
    let (status, body) = node.post("/admin/v1/auth/sandbox/policies", policy).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let approval = node.pay(900).await.unwrap();
    assert_eq!(node.pay(900).await.as_ref(), Some(&approval));
    assert_eq!(node.paid().await, NOTHING);

    // Approving does not run anything by itself. A repeated approval and a late refusal of the
    // same request change nothing.
    for granted in [true, true, false] {
        let (status, body) = node.decide(&approval, granted).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "GRANTED", "{body}");
    }
    assert_eq!(node.paid().await, NOTHING);

    // Another amount needs an approval of its own and does not use up this one.
    let other = node.pay(901).await.unwrap();
    assert_ne!(other, approval);
    assert_eq!(node.paid().await, NOTHING);

    let calls = tokio::join!(node.pay(900), node.pay(900), node.pay(900), node.pay(900));
    let calls = [calls.0, calls.1, calls.2, calls.3];
    assert_eq!(calls.iter().filter(|c| c.is_none()).count(), 1, "{calls:?}");
    assert_eq!(node.paid().await, [900]);

    // Approving the used request again does not allow a second run, also after a restart.
    node.decide(&approval, true).await;
    assert_ne!(node.pay(900).await.unwrap(), approval);
    node.stop().await;
    let node = Node::start(dir.path()).await;
    node.decide(&approval, true).await;
    assert_ne!(node.pay(900).await.unwrap(), approval);
    assert_eq!(node.paid().await, [900]);

    // A refused request never runs.
    node.decide(&other, false).await;
    assert_ne!(node.pay(901).await, Some(other));
    assert_eq!(node.paid().await, [900]);
    node.stop().await;
}
