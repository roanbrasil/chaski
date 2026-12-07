//! Runnable Phase 1 example: boots an embedded Chaski server, runs durable pub/sub
//! with consumer-group ack, and executes a request-reply roundtrip.
//!
//! Run with: `cargo run -p chaski-client --example pubsub_reqrep`

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use chaski_client::ChaskiClient;
use chaski_proto::v1::{CloudEventEnvelope, StartPosition};
use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;
use tokio_stream::StreamExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        http_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
    };

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = spawn_server(cfg, async move {
        let _ = shutdown_rx.await;
    })
    .await?;

    let endpoint = format!("http://{}", server.grpc_addr);
    println!(
        "Chaski server listening on gRPC={endpoint} HTTP=http://{}",
        server.http_addr
    );

    let mut client = ChaskiClient::connect(&endpoint).await?;

    // 1. Create a stream and publish an event
    client.create_stream("default", "tasks", 2, true).await?;
    let receipt = client
        .publish_payload(
            "default",
            "tasks",
            "agent.task.submitted",
            "task-001",
            Bytes::from_static(br#"{"instruction":"Analyze Q4 metrics"}"#),
        )
        .await?;
    println!(
        "Published event id={} to partition={} seq={}",
        receipt.message_id, receipt.partition, receipt.sequence
    );

    // 2. Consume from durable consumer group and acknowledge
    let mut sub = client
        .subscribe("default", "tasks", "analysts", StartPosition::Earliest)
        .await?;
    if let Some(Ok(delivery)) = tokio::time::timeout(Duration::from_secs(2), sub.next()).await? {
        let payload = delivery
            .event
            .as_ref()
            .map(|e| String::from_utf8_lossy(&e.payload).into_owned())
            .unwrap_or_default();
        println!(
            "Received delivery={} payload={payload}",
            delivery.delivery_id
        );
        client
            .ack("default", "tasks", "analysts", &delivery.delivery_id)
            .await?;
        println!("Acknowledged delivery {}", delivery.delivery_id);
    }
    drop(sub);

    // 3. Request-Reply
    client.create_stream("default", "rpc", 1, true).await?;
    let mut worker = ChaskiClient::connect(&endpoint).await?;
    let mut worker_sub = worker
        .subscribe("default", "rpc", "", StartPosition::Earliest)
        .await?;
    let mut reply_sender = ChaskiClient::connect(&endpoint).await?;
    let worker_handle = tokio::spawn(async move {
        while let Some(Ok(del)) = worker_sub.next().await {
            if let Some(req) = del.event
                && !req.reply_to.is_empty()
            {
                let reply = CloudEventEnvelope {
                    correlation_id: req.correlation_id,
                    event_type: "agent.reply".to_owned(),
                    payload: Bytes::from_static(br#"{"result":"Q4 revenue up 18%"}"#),
                    ..Default::default()
                };
                let _ = reply_sender.publish("default", &req.reply_to, reply).await;
            }
        }
    });

    let reply = client
        .request(
            "default",
            "rpc",
            CloudEventEnvelope {
                event_type: "agent.query".to_owned(),
                payload: Bytes::from_static(br#"{"question":"Q4 summary?"}"#),
                ..Default::default()
            },
            3_000,
        )
        .await?;
    println!(
        "Request-reply received: {}",
        String::from_utf8_lossy(&reply.payload)
    );

    worker_handle.abort();
    drop(client);
    drop(worker);
    let _ = shutdown_tx.send(());
    server.handle.await??;
    println!("Graceful shutdown complete.");
    Ok(())
}
