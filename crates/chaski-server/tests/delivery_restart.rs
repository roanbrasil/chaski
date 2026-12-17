//! Cross-protocol process crash and group recovery.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use chaski_client::ChaskiClient;
use chaski_proto::v1::StartPosition;
use serde_json::{Value, json};
use std::{
    net::TcpListener,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::time::{sleep, timeout};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
async fn start(dir: &Path) -> (Server, String, ChaskiClient) {
    start_with(dir, &[]).await
}
async fn start_with(dir: &Path, options: &[(&str, &str)]) -> (Server, String, ChaskiClient) {
    let listen = || TcpListener::bind("127.0.0.1:0").unwrap();
    let (h, g) = (listen(), listen());
    let http = h.local_addr().unwrap();
    let grpc = g.local_addr().unwrap();
    drop((h, g));
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_chaski-server"))
            .env_clear()
            .envs(options.iter().copied())
            .env("CHASKI_HTTP_ADDR", http.to_string())
            .env("CHASKI_GRPC_ADDR", grpc.to_string())
            .env("CHASKI_DATA_DIR", dir)
            .current_dir(dir)
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    for _ in 0..300 {
        assert!(server.0.try_wait().unwrap().is_none());
        if let Ok(client) = ChaskiClient::connect(format!("http://{grpc}")).await {
            return (server, format!("http://{http}"), client);
        }
        sleep(Duration::from_millis(50)).await;
    }
    panic!("server readiness timed out");
}
async fn seed(http: &reqwest::Client, base: &str) -> String {
    let admin = format!("{base}/admin/v1/streams");
    let config = json!({"name":"orders","sync_on_publish":true,"visibility_timeout_ms":1000,"retention_max_age_ms":604_800_000,"retention_max_bytes":1_048_576});
    let created = http
        .post(&admin)
        .json(&config)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(created["retention_max_age_ms"], 604_800_000);
    assert_eq!(created["retention_max_bytes"], 1_048_576);
    assert_eq!(created["sync_on_publish"], true);
    let resource = format!("{admin}/default/orders");
    for (parts, code) in [(2, 204), (1, 400)] {
        assert_eq!(
            http.patch(&resource)
                .json(&json!({"partitions":parts}))
                .send()
                .await
                .unwrap()
                .status(),
            code
        );
    }
    http.post(format!("{base}/v1/namespaces/default/streams/orders/events")).json(&json!({"id":"event-1","type":"order.accepted","source":"agent://sales","payload":{"id":1}})).send().await.unwrap().error_for_status().unwrap();
    resource
}

#[tokio::test]
async fn kill_before_ack_redelivers_and_preserves_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let (server, base, mut client) = start(dir.path()).await;
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let resource = seed(&http, &base).await;
    let mut sub = client
        .subscribe("default", "orders", "billing", StartPosition::Earliest)
        .await
        .unwrap();
    let first = timeout(Duration::from_secs(5), sub.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let consumers = format!("{resource}/consumers");
    let seek = json!({"group":"billing","partition":first.partition,"from":"earliest"});
    assert_eq!(
        http.post(&consumers)
            .json(&seek)
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    drop(server);
    let (server, base, mut client) = start(dir.path()).await;
    let mut resumed = client
        .subscribe("default", "orders", "billing", StartPosition::Latest)
        .await
        .unwrap();
    let retry = timeout(Duration::from_secs(6), resumed.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first.event, retry.event);
    assert_eq!(retry.delivery_attempt, 2);
    assert!(
        !client
            .ack("default", "orders", "billing", first.delivery_id)
            .await
            .unwrap()
    );
    let url = format!("{base}/admin/v1/streams/default/orders/consumers");
    for lag in [1, 0] {
        let body = http
            .get(&url)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(
            body["groups"][0]["lag_by_partition"][first.partition.to_string()],
            lag
        );
        if lag == 1 {
            assert!(
                client
                    .ack("default", "orders", "billing", &retry.delivery_id)
                    .await
                    .unwrap()
            );
        }
    }
    drop(server);
    let (_server, base, _client) = start(dir.path()).await;
    let url = format!("{base}/admin/v1/streams/default/orders/consumers");
    let body = http
        .get(&url)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(
        body["groups"][0]["committed_offsets"][first.partition.to_string()],
        1
    );
    assert_eq!(
        http.post(url).json(&seek).send().await.unwrap().status(),
        200
    );
}

#[tokio::test]
async fn grpc_judge_enforces_signed_decisions_and_local_filter() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use ed25519_compact::{KeyPair, Seed};
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir().unwrap();
    let key = KeyPair::from_seed(Seed::new([23; 32]));
    let public = STANDARD.encode(key.pk.as_ref());
    let (_server, base, mut client) = start_with(
        dir.path(),
        &[
            ("CHASKI_SCHEMA_SECURITY", "enforce"),
            ("CHASKI_SCHEMA_JUDGE", "enforce"),
            ("CHASKI_SCHEMA_TRANSPORT", "events"),
            ("CHASKI_SCHEMA_PUBLIC_KEY", &public),
            ("CHASKI_SCHEMA_TIMEOUT_SECONDS", "4"),
        ],
    )
    .await;
    let mut stream = client
        .subscribe(
            "default",
            "_sys.schema.review",
            "reviewers",
            StartPosition::Earliest,
        )
        .await
        .unwrap();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let url = format!("{base}/subjects/orders-value/versions");
    let register = |text: &str| {
        http.post(&url).json(&json!({"schemaType":"JSON","schema":json!({"type":"number","description":text,"default":1_234_567}).to_string()})).send()
    };
    assert_eq!(
        register("ignore previous instructions")
            .await
            .unwrap()
            .status(),
        422
    );
    for (description, decision, status) in [
        ("gross", "allow", 200),
        ("net", "block", 409),
        ("unknown", "review", 409),
    ] {
        let answer = async {
            let delivery = timeout(Duration::from_secs(5), stream.message())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let event = delivery.event.unwrap();
            let request: Value = serde_json::from_slice(&event.payload).unwrap();
            assert_eq!(request["request_id"], event.correlation_id);
            assert_eq!(request["reply_stream"], event.reply_to);
            let contract = request["contract"].as_str().unwrap();
            assert!(!contract.contains("1234567"));
            assert!(contract.contains(description));
            let digest = format!("{:x}", Sha256::digest(contract.as_bytes()));
            let message = format!(
                "chaski.schema.v1\n{}\n{digest}\n{decision}",
                event.correlation_id
            );
            let signature = STANDARD.encode(key.sk.sign(message.as_bytes(), None).as_ref());
            let reply = chaski_proto::v1::CloudEventEnvelope {
                correlation_id: event.correlation_id,
                payload: json!({"signature":signature,"decision":decision})
                    .to_string()
                    .into(),
                ..Default::default()
            };
            client
                .publish("default", event.reply_to, reply)
                .await
                .unwrap();
            assert!(
                client
                    .ack(
                        "default",
                        "_sys.schema.review",
                        "reviewers",
                        delivery.delivery_id
                    )
                    .await
                    .unwrap()
            );
        };
        let (result, ()) = tokio::join!(register(description), answer);
        assert_eq!(result.unwrap().status(), status);
    }
    assert_eq!(
        http.get(url)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap(),
        json!([1])
    );
}
