#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_core::SubscriptionOptions;
use chaski_log::StreamConfig;
use chaski_proto::v1::StartPosition;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

#[tokio::test]
async fn prometheus_metrics_causation_orphans_replay_diff_and_dlq_redrive_e2e() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };

    let (tx, rx) = oneshot::channel::<()>();
    let running = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();

    for name in ["pipeline", "pipeline.replay"] {
        let mut sc = StreamConfig::new("default", name);
        sc.schemaless = true;
        sc.max_deliveries = 1;
        running.broker.create_stream(sc).unwrap();
    }

    // Create a stale task (threshold 0ms will catch it immediately)
    let _task = running
        .task_manager
        .submit_task(
            "default",
            "invoice.audit",
            Some("agent-1".to_owned()),
            None,
            json!({"id": "inv-1"}),
            0,
        )
        .await
        .unwrap();

    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    // 1. Publish causal events + 1 orphan event over HTTP
    let r1: Value = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/pipeline/events"
        ))
        .json(&json!({
            "id": "e-1",
            "type": "step.started",
            "task_id": "t-1",
            "payload": { "step": 1 }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r1["sequence"], 1);

    client
        .post(format!(
            "{base}/v1/namespaces/default/streams/pipeline/events"
        ))
        .json(&json!({
            "id": "e-2",
            "type": "step.finished",
            "task_id": "t-1",
            "causation_id": "e-1",
            "payload": { "step": 2 }
        }))
        .send()
        .await
        .unwrap();

    client
        .post(format!(
            "{base}/v1/namespaces/default/streams/pipeline/events"
        ))
        .json(&json!({
            "id": "e-orphan",
            "type": "step.dangling",
            "task_id": "t-1",
            "causation_id": "does-not-exist",
            "payload": { "step": 99 }
        }))
        .send()
        .await
        .unwrap();

    // 2. GET /metrics (Prometheus exposition)
    let metrics_resp = client.get(format!("{base}/metrics")).send().await.unwrap();
    assert_eq!(metrics_resp.status(), 200);
    let metrics_text = metrics_resp.text().await.unwrap();
    assert!(metrics_text.contains("chaski_uptime_seconds"));
    assert!(metrics_text.contains("chaski_security_audit_append_failures_total 0"));
    assert!(metrics_text.contains("chaski_security_audit_lock_wait_microseconds_total "));
    for stage in ["handler", "validation", "broker", "extensions"] {
        let expected =
            format!("chaski_http_publish_duration_microseconds_count{{stage=\"{stage}\"}} 3");
        assert!(
            metrics_text.lines().any(|line| line == expected),
            "{expected}"
        );
    }
    assert!(
        metrics_text
            .contains("chaski_stream_messages_total{namespace=\"default\",stream=\"pipeline\"} 3")
    );
    assert!(metrics_text.contains("chaski_tasks_total{state=\"SUBMITTED\"} 1"));
    assert!(metrics_text.contains("chaski_ai_gateway_requests_total"));
    assert!(metrics_text.contains("chaski_mcp_tool_calls_total"));
    assert!(metrics_text.contains("chaski_a2a_messages_total"));

    // 3. GET /admin/v1/causation
    let graph: Value = client
        .get(format!(
            "{base}/admin/v1/causation?namespace=default&task_id=t-1"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(graph["nodes"].as_array().unwrap().len(), 3);
    assert_eq!(graph["edges"].as_array().unwrap().len(), 1);
    assert_eq!(graph["orphan_ids"][0], "e-orphan");

    // 4. GET /admin/v1/orphans (stale_ms=0 catches both orphan event + non-terminal task)
    let orphans: Value = client
        .get(format!(
            "{base}/admin/v1/orphans?namespace=default&stale_ms=0"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(orphans["orphan_events"].as_array().unwrap().len(), 1);
    assert_eq!(orphans["stale_tasks"].as_array().unwrap().len(), 1);
    assert_eq!(orphans["total_orphans"], 2);

    // 5. POST /admin/v1/replay/run & POST /admin/v1/replay/diff
    let run: Value = client
        .post(format!("{base}/admin/v1/replay/run"))
        .json(&json!({
            "namespace": "default",
            "source_stream": "pipeline",
            "target_stream": "pipeline.replay"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(run["replayed_count"], 3);

    let diff: Value = client
        .post(format!("{base}/admin/v1/replay/diff"))
        .json(&json!({
            "namespace": "default",
            "baseline_stream": "pipeline",
            "candidate_stream": "pipeline.replay"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(diff["identical"], true);
    assert_eq!(diff["matched_count"], 3);

    // 6. Trigger DLQ and triage + redrive via HTTP
    let mut sub = running
        .broker
        .subscribe(SubscriptionOptions {
            namespace: "default".to_owned(),
            stream: "pipeline".to_owned(),
            consumer_group: "cg-1".to_owned(),
            consumer_id: "c-1".to_owned(),
            start_position: StartPosition::Earliest,
            start_sequence: 1,
            start_timestamp_ns: 0,
            max_in_flight: 1,
            visibility_timeout_ms: 5_000,
            max_deliveries: 1,
        })
        .await
        .unwrap();
    let d = sub.recv().await.unwrap();
    running
        .broker
        .nack("default", "pipeline", "cg-1", &d.delivery_id, "bad json", 0)
        .await
        .unwrap();
    drop(sub);

    let dlq: Value = client
        .get(format!("{base}/admin/v1/dlq/default/pipeline?group=cg-1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dlq["count"], 1);
    assert_eq!(dlq["entries"][0]["reason"], "bad json");

    let redrive: Value = client
        .post(format!("{base}/admin/v1/dlq/default/pipeline/redrive"))
        .json(&json!({ "group": "cg-1" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(redrive["redriven_count"], 1);

    // 7. GET /admin/v1/topology
    let topo: Value = client
        .get(format!("{base}/admin/v1/topology"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let topo_nodes = topo["nodes"].as_array().unwrap();
    assert!(topo_nodes.iter().any(|n| n["id"] == "broker:chaski"));
    assert!(
        topo_nodes
            .iter()
            .any(|n| n["id"] == "stream:default/pipeline")
    );
    assert!(topo_nodes.iter().any(|n| n["kind"] == "llm_provider"));

    let _ = tx.send(());
    running.handle.await.unwrap().unwrap();
}
