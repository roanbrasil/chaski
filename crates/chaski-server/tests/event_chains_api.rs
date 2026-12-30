//! The limit for chains of events over HTTP, gRPC and MCP.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_proto::v1::broker_service_client::BrokerServiceClient;
use chaski_proto::v1::{CloudEventEnvelope, PublishRequest};
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn a_chain_ends_at_the_limit_on_every_protocol() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (_stop, rx) = tokio::sync::oneshot::channel::<()>();
    let server = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    server.broker.limit_chains(2).unwrap();
    let base = format!("http://{}", server.http_addr);
    let http = reqwest::Client::new();
    let post = async |path: &str, body: Value| {
        let sent = http.post(format!("{base}{path}")).json(&body).send();
        let answer = sent.await.unwrap();
        let status = answer.status().as_u16();
        (status, answer.json::<Value>().await.unwrap_or_default())
    };
    let stream = json!({ "name": "talk", "schemaless": true });
    post("/admin/v1/streams", stream).await;

    let events = "/v1/namespaces/default/streams/talk/events";
    let body = |id: &str, cause: &str| json!({ "id": id, "type": "t", "causation_id": cause, "payload": id });
    assert_eq!(post(events, body("e0", "")).await.0, 202);
    let tool = |cause: &str| {
        json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
            "name": "chaski_publish",
            "arguments": { "stream": "talk", "event_type": "t", "payload": 1, "causation_id": cause },
        }})
    };
    let (_, first) = post("/mcp", tool("e0")).await;
    let id = first["result"]["structuredContent"]["message_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{first}"))
        .to_owned();
    assert_eq!(post(events, body("e2", &id)).await.0, 202);

    let (status, refused) = post(events, body("e3", "e2")).await;
    assert_eq!(status, 422, "{refused}");
    assert!(refused["error"].as_str().unwrap().contains("'e2'"));
    let (_, refused) = post("/mcp", tool("e2")).await;
    assert!(refused.to_string().contains("led to it"), "{refused}");
    let guarded =
        json!({ "stream": "talk", "event_type": "t", "causation_id": "e2", "payload": 1 });
    let (status, refused) = post("/v1/events/guarded-publish", guarded).await;
    assert_eq!(status, 422, "{refused}");
    let mut grpc = BrokerServiceClient::connect(format!("http://{}", server.grpc_addr))
        .await
        .unwrap();
    let refused = grpc
        .publish(PublishRequest {
            namespace: "default".to_owned(),
            stream: "talk".to_owned(),
            event: Some(CloudEventEnvelope {
                id: "e3".to_owned(),
                event_type: "t".to_owned(),
                causation_id: "e2".to_owned(),
                ..Default::default()
            }),
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);

    let metrics = http.get(format!("{base}/metrics")).send().await.unwrap();
    let metrics = metrics.text().await.unwrap();
    assert!(
        metrics.contains("\nchaski_event_chain_refused_total 4\n"),
        "{metrics}"
    );
}
