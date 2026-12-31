#![allow(clippy::unwrap_used)]
//! Refused publications tell the client when to try again.

use chaski_log::{FsyncPolicy, StreamConfig};
use chaski_proto::v1::broker_service_client::BrokerServiceClient;
use chaski_proto::v1::{CloudEventEnvelope, PublishRequest};
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;
use tonic_types::StatusExt as _;

#[tokio::test]
async fn a_refused_publication_says_when_to_try_again() {
    let dir = tempdir().unwrap();
    let (_stop, stopped) = oneshot::channel::<()>();
    let server = spawn_server(
        ServerConfig {
            data_dir: dir.path().to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        },
        async move {
            let _ = stopped.await;
        },
    )
    .await
    .unwrap();
    let mut config = StreamConfig::new("default", "orders");
    config.schemaless = true;
    config.fsync_policy = FsyncPolicy::Always;
    server.broker.create_stream(config).unwrap();
    server.broker.limit_ingress(1).unwrap();
    let base = format!("http://{}", server.http_addr);
    let http = reqwest::Client::new();
    let publish = || {
        http.post(format!(
            "{base}/v1/namespaces/default/streams/orders/events"
        ))
        .json(&json!({"id": "a", "type": "test", "payload": {}}))
        .send()
    };
    let request = || PublishRequest {
        namespace: "default".into(),
        stream: "orders".into(),
        event: Some(CloudEventEnvelope {
            id: "b".into(),
            source: "test".into(),
            event_type: "test".into(),
            payload: b"{}".to_vec().into(),
            ..Default::default()
        }),
    };
    let mut grpc = BrokerServiceClient::connect(format!("http://{}", server.grpc_addr))
        .await
        .unwrap();

    let slot = server.broker.try_ingress().unwrap();
    let refused = publish().await.unwrap();
    assert_eq!(refused.status(), 429);
    assert_eq!(refused.headers()["retry-after"], "1");
    let body: Value = refused.json().await.unwrap();
    assert_eq!(body["code"], "PUBLISH_CAPACITY_REACHED");
    assert_eq!(body["retry_after_ms"], 50);
    let refused = grpc.publish(request()).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::ResourceExhausted);
    let hint = refused.get_details_retry_info().unwrap().retry_delay;
    assert_eq!(hint, Some(std::time::Duration::from_millis(50)));

    drop(slot);
    assert!(publish().await.unwrap().status().is_success());
    grpc.publish(request()).await.unwrap();
    let metrics = http.get(format!("{base}/metrics")).send().await.unwrap();
    let metrics = metrics.text().await.unwrap();
    let appended: u64 = metrics
        .lines()
        .filter_map(|line| line.strip_prefix("chaski_writer_lane_wait_microseconds_count{"))
        .map(|line| line.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
        .sum();
    assert_eq!(appended, 2, "refused publications never reach a lane");
    for lane in 0..2 {
        assert!(metrics.contains(&format!("chaski_writer_lane_waiting{{lane=\"{lane}\"}} 0")));
    }
}
