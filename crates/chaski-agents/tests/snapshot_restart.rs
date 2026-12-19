#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use bytes::Bytes;
use chaski_core::{Broker, SubscriptionOptions};
use chaski_log::StreamConfig;
use chaski_proto::v1::{CloudEventEnvelope, StartPosition};
use tempfile::tempdir;

fn make_event(id: &str, key: &str, payload: &str) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id: id.to_owned(),
        source: "chaski://test/agent".to_owned(),
        event_type: "test.event".to_owned(),
        partition_key: key.to_owned(),
        payload: Bytes::from(payload.to_owned()),
        ..Default::default()
    }
}
fn group_opts(group: &str) -> SubscriptionOptions {
    SubscriptionOptions {
        namespace: "default".into(),
        stream: "jobs".into(),
        consumer_group: group.into(),
        consumer_id: String::new(),
        start_position: StartPosition::Earliest,
        start_sequence: 1,
        start_timestamp_ns: 0,
        max_in_flight: 8,
        visibility_timeout_ms: 2000,
        max_deliveries: 3,
    }
}
use chaski_agents::backpressure::{Policy, Snapshot, batches};

#[tokio::test]
async fn partial_ack_restart() {
    const KEY: &str = "CHASKI_SNAPSHOT_RESTART_TEST_DIR";
    if let Some(path) = std::env::var_os(KEY) {
        let broker = Broker::open(path).unwrap();
        let mut cfg = StreamConfig::new("default", "jobs");
        cfg.partitions = 1;
        broker.create_stream(cfg).unwrap();
        for i in 1..=256 {
            broker
                .publish("default", "jobs", make_event(&i.to_string(), "a", "state"))
                .await
                .unwrap();
        }
        let mut rx = broker.subscribe(group_opts("projection")).await.unwrap();
        let mut pending = Vec::new();
        for _ in 0..8 {
            pending.push(
                tokio::time::timeout(Duration::from_secs(5), rx.recv())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        let sizes: Vec<_> = batches(&pending, Policy::LatestSnapshot, |d| {
            (d.sequence != 5).then_some(Snapshot {
                scope: "default/jobs/0",
                entity: "a",
                revision: d.sequence,
            })
        })
        .map(<[_]>::len)
        .collect();
        assert_eq!(sizes, [4, 1, 3]);
        for d in &pending[..2] {
            assert!(
                broker
                    .ack("default", "jobs", "projection", &d.delivery_id)
                    .unwrap()
            );
        }
        // Exit without running broker destructors mid-group.
        std::process::exit(0);
    }
    let dir = tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "partial_ack_restart"])
        .env(KEY, dir.path())
        .status()
        .unwrap();
    assert!(status.success());
    let broker = Broker::open(dir.path()).unwrap();
    for (group, start) in [("projection", 3), ("audit", 1)] {
        // Fresh deliveries can wait for the entire old lease plus retry polling
        // and durable processing. Give them a separate recovery budget.
        let mut recovery = group_opts(group);
        recovery.visibility_timeout_ms = 15_000;
        let mut rx = broker.subscribe(recovery).await.unwrap();
        let mut seen = Vec::new();
        let mut buffer = chaski_agents::backpressure::SequenceBuffer::new(start, 8);
        for _ in start..=256 {
            let d = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .unwrap()
                .unwrap();
            // Unexpired leases permit later deliveries before retry.
            let retry = group == "projection" && (3..=8).contains(&d.sequence);
            assert_eq!(d.delivery_attempt, if retry { 2 } else { 1 });
            let ready = if group == "projection" {
                buffer
                    .offer(d.sequence, d)
                    .unwrap_or_else(|_| panic!("unexpected gap or duplicate"))
            } else {
                vec![d]
            };
            for d in ready {
                seen.push(d.sequence);
                assert!(
                    broker
                        .ack("default", "jobs", group, &d.delivery_id)
                        .unwrap()
                );
            }
        }
        assert_eq!(seen, (start..=256).collect::<Vec<_>>());
    }
}
