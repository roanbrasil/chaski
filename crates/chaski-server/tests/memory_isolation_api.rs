//! Agent memory belongs to the agent that wrote it, also in a shared namespace and after a
//! restart.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;
use std::time::Duration;

use chaski_server::{RunningServer, ServerConfig, spawn_server};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

const FORBIDDEN: i64 = -32001;
const ID_TAKEN: i64 = -32603;
const SECRET: &str = "Acme pays invoices with the corporate card";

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

    async fn key(&self, subject: &str, role: &str, namespace: &str) -> String {
        let created = Client::new()
            .post(format!("{}/admin/v1/auth/keys", self.base))
            .json(&json!({
                "subject": subject, "kind": role, "namespaces": [namespace], "roles": [role]
            }))
            .send()
            .await
            .unwrap();
        let created: Value = created.json().await.unwrap();
        created["token"].as_str().unwrap().to_owned()
    }

    /// Calls a memory tool and returns its answer, or the code of the refusal.
    async fn call(&self, token: &str, tool: &str, arguments: Value) -> Result<Value, i64> {
        let answer = Client::new()
            .post(format!("{}/mcp", self.base))
            .bearer_auth(token)
            .json(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "name": tool, "arguments": arguments }
            }))
            .send()
            .await
            .unwrap();
        let answer: Value = answer.json().await.unwrap();
        if let Some(code) = answer["error"]["code"].as_i64() {
            return Err(code);
        }
        let text = answer["result"]["content"][0]["text"].as_str().unwrap();
        Ok(serde_json::from_str(text).unwrap())
    }

    /// Searches for the text of the secret and returns the IDs found.
    async fn search(&self, token: &str, mut scope: Value) -> Result<Vec<String>, i64> {
        scope["query"] = json!(SECRET);
        scope["top_k"] = json!(10);
        let found = self.call(token, "chaski_memory_search", scope).await?;
        let hits = found["hits"].as_array().unwrap().iter();
        Ok(hits
            .map(|hit| hit["entry"]["id"].as_str().unwrap().to_owned())
            .collect())
    }

    /// Everything another agent can try in order to reach the memory of agent A.
    async fn assert_hidden_from(&self, other: &str, own: &str) {
        assert_eq!(self.search(other, json!({})).await.unwrap(), [own]);
        for scope in [
            json!({ "agent_id": "a" }),
            json!({ "namespace": "team-a", "agent_id": "a" }),
        ] {
            assert_eq!(self.search(other, scope).await, Err(FORBIDDEN));
        }
        let entry = format!("{}/admin/v1/memory/secret", self.base);
        let http = Client::new();
        for request in [http.get(&entry), http.delete(&entry)] {
            let status = request.bearer_auth(other).send().await.unwrap().status();
            assert_eq!(status, StatusCode::FORBIDDEN);
        }
    }

    /// A finds its entry, with the original text, whether or not it names itself.
    async fn assert_kept_for(&self, a: &str) {
        for scope in [json!({}), json!({ "agent_id": "a" })] {
            assert_eq!(self.search(a, scope).await.unwrap(), ["secret"]);
        }
        let query = json!({ "query": SECRET });
        let found = self.call(a, "chaski_memory_search", query).await.unwrap();
        assert_eq!(found["hits"][0]["entry"]["content"], SECRET);
    }
}

#[tokio::test]
async fn memory_is_isolated_between_identities_and_survives_a_restart() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    let admin = node.key("admin:root", "admin", "*").await;
    let a = node.key("agent:a", "agent", "team-a").await;
    let b = node.key("agent:b", "agent", "team-b").await;
    let c = node.key("agent:c", "agent", "team-a").await;
    let enforced = Client::new()
        .post(format!("{}/admin/v1/auth/enforce", node.base))
        .bearer_auth(&admin)
        .json(&json!({ "enforce": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(enforced.status(), StatusCode::OK);

    // The namespace and the agent come from the credential, because the call names neither.
    let entry = json!({ "id": "secret", "content": SECRET });
    let saved = node.call(&a, "chaski_memory_upsert", entry).await.unwrap();
    assert_eq!(saved["namespace"], "team-a");
    assert_eq!(saved["agent_id"], "a");
    node.assert_kept_for(&a).await;

    // B works in another namespace and C in the one of A.
    for (other, id) in [(&b, "b-own"), (&c, "c-own")] {
        // An entry of its own, so that a broken search does not look like isolation.
        let own = json!({ "id": id, "content": SECRET });
        node.call(other, "chaski_memory_upsert", own).await.unwrap();
        node.assert_hidden_from(other, id).await;

        let text = "Acme pays in cash";
        let same_id = json!({ "id": "secret", "content": text });
        let refused = node.call(other, "chaski_memory_upsert", same_id).await;
        assert_eq!(refused, Err(ID_TAKEN));
        for id in ["secret", "forged"] {
            let forged =
                json!({ "id": id, "namespace": "team-a", "agent_id": "a", "content": text });
            let refused = node.call(other, "chaski_memory_upsert", forged).await;
            assert_eq!(refused, Err(FORBIDDEN));
        }
    }
    let outside = json!({ "namespace": "team-a" });
    assert_eq!(node.search(&b, outside).await, Err(FORBIDDEN));
    node.assert_kept_for(&a).await;
    node.stop().await;

    let node = Node::start(dir.path()).await;
    node.assert_kept_for(&a).await;
    node.assert_hidden_from(&b, "b-own").await;
    node.assert_hidden_from(&c, "c-own").await;

    // An administrator sees the entries of every agent in the namespace.
    let all = json!({ "namespace": "team-a" });
    let mut found = node.search(&admin, all).await.unwrap();
    found.sort();
    assert_eq!(found, ["c-own", "secret"]);
    node.stop().await;
}
