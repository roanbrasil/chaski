//! Prompts and reflection policies survive a restart of the server.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn prompts_and_reflection_policies_survive_a_restart() {
    let dir = tempdir().unwrap();
    let http = reqwest::Client::new();
    for start in 0..3 {
        let cfg = ServerConfig {
            data_dir: dir.path().to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        };
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let stop = async move { rx.await.unwrap_or(()) };
        let srv = spawn_server(cfg, stop).await.unwrap();
        let base = format!("http://{}/admin/v1", srv.http_addr);
        let post = async |path: &str, body: Value| -> Value {
            let answer = http.post(format!("{base}{path}")).json(&body).send().await;
            let answer = answer.unwrap();
            assert_eq!(answer.status(), 201, "{path}");
            answer.json().await.unwrap()
        };
        let get = async |path: &str| -> Value {
            let answer = http.get(format!("{base}{path}")).send().await.unwrap();
            answer.json().await.unwrap()
        };
        let policy = format!("{base}/reflection/policies/default/answers");
        if start == 0 {
            post(
                "/prompts",
                json!({ "name": "triage", "template": "one", "alias": "production" }),
            )
            .await;
            post("/prompts", json!({ "name": "triage", "template": "two" })).await;
            post(
                "/reflection/policies",
                json!({ "source_stream": "answers", "repair_stream": "repairs" }),
            )
            .await;
        } else if start == 1 {
            assert_eq!(get("/prompts/triage").await["template"], "two");
            assert_eq!(
                get("/prompts/triage?ref=production").await["template"],
                "one"
            );
            let next = post("/prompts", json!({ "name": "triage", "template": "three" })).await;
            assert_eq!(next["version"], 3);
            let policies = get("/reflection/policies").await;
            assert_eq!(policies["policies"][0]["repair_stream"], "repairs");
            assert_eq!(http.delete(&policy).send().await.unwrap().status(), 200);
        } else {
            assert_eq!(http.delete(&policy).send().await.unwrap().status(), 404);
        }
        let _ = tx.send(());
        srv.handle.await.unwrap().unwrap();
    }
}
