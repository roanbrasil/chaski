//! End-to-end integration test spinning up `chaski-server` (gRPC + HTTP)
//! and exercising `ChaskiClient` across streams, pub/sub, consumer groups, and request-reply.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use chaski_client::ChaskiClient;
use chaski_proto::v1::{CloudEventEnvelope, StartPosition};
use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;
use tokio_stream::StreamExt;

#[tokio::test]
async fn grpc_end_to_end_pubsub_and_request_reply() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        http_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
    };

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let running = spawn_server(cfg, async move {
        let _ = shutdown_rx.await;
    })
    .await
    .unwrap();

    let endpoint = format!("http://{}", running.grpc_addr);
    let mut client = ChaskiClient::connect(&endpoint).await.unwrap();

    // 1. Create stream & list streams
    client
        .create_stream("default", "agent-events", 2, true)
        .await
        .unwrap();
    let streams = client.list_streams("default").await.unwrap();
    assert_eq!(streams.len(), 1);

    // 2. Publish & consume via durable consumer group + ack
    let pub_resp = client
        .publish_payload(
            "default",
            "agent-events",
            "agent.task.created",
            "task-1",
            Bytes::from_static(br#"{"goal":"summarize"}"#),
        )
        .await
        .unwrap();
    assert_eq!(pub_resp.sequence, 1);

    let mut sub = client
        .subscribe(
            "default",
            "agent-events",
            "workers",
            StartPosition::Earliest,
        )
        .await
        .unwrap();

    let delivery = tokio::time::timeout(Duration::from_secs(2), sub.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(delivery.sequence, 1);
    assert_eq!(
        delivery.event.as_ref().unwrap().payload,
        Bytes::from_static(br#"{"goal":"summarize"}"#)
    );

    let acked = client
        .ack("default", "agent-events", "workers", &delivery.delivery_id)
        .await
        .unwrap();
    assert!(acked);
    drop(sub);

    // 3. Request-reply over gRPC
    client
        .create_stream("default", "agent-rpc", 1, true)
        .await
        .unwrap();

    let mut responder_client = ChaskiClient::connect(&endpoint).await.unwrap();
    let mut responder_sub = responder_client
        .subscribe("default", "agent-rpc", "", StartPosition::Earliest)
        .await
        .unwrap();
    let mut reply_pub = ChaskiClient::connect(&endpoint).await.unwrap();
    let responder_handle = tokio::spawn(async move {
        while let Some(Ok(del)) = responder_sub.next().await {
            if let Some(req) = del.event
                && !req.reply_to.is_empty()
            {
                let reply = CloudEventEnvelope {
                    correlation_id: req.correlation_id,
                    event_type: "agent.rpc.reply".to_owned(),
                    payload: Bytes::from_static(b"hello-from-worker"),
                    ..Default::default()
                };
                let _ = reply_pub.publish("default", &req.reply_to, reply).await;
            }
        }
    });

    let req = CloudEventEnvelope {
        event_type: "agent.rpc.call".to_owned(),
        payload: Bytes::from_static(b"ping"),
        ..Default::default()
    };
    let reply = client
        .request("default", "agent-rpc", req, 2_000)
        .await
        .unwrap();
    assert_eq!(reply.payload, Bytes::from_static(b"hello-from-worker"));

    // Close active client streams before graceful server shutdown
    responder_handle.abort();
    drop(client);
    drop(responder_client);
    let _ = shutdown_tx.send(());
    running.handle.await.unwrap().unwrap();
}
