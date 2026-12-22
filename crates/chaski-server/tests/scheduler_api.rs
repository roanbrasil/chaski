//! End-to-end HTTP test for Recurring Event Scheduler & Workflow Timers (`/admin/v1/schedules`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::time::Duration;

use chaski_core::TIMERS_AUDIT_STREAM;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::json;
use tempfile::tempdir;

#[tokio::test]
async fn recurring_scheduler_http_api_auto_fires_pauses_triggers_and_deletes() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };

    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let srv = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    let base = format!("http://{}", srv.http_addr);
    let client = reqwest::Client::new();

    // 1. Create a fast recurring schedule (@every 60ms, max_runs=2)
    let created: serde_json::Value = client
        .post(format!("{base}/admin/v1/schedules"))
        .json(&json!({
            "id": "heartbeat-agent",
            "namespace": "default",
            "stream": "agent.heartbeats",
            "event_type": "agent.heartbeat.tick",
            "partition_key": "fleet",
            "payload": { "kind": "watchdog" },
            "cron": "@every 60ms",
            "max_runs": 2
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(created["id"], "heartbeat-agent");
    assert_eq!(created["interval_ms"], 60);

    // 2. Wait briefly for the background scheduler loop to fire twice and auto-pause
    tokio::time::sleep(Duration::from_millis(320)).await;

    let fetched: serde_json::Value = client
        .get(format!("{base}/admin/v1/schedules/heartbeat-agent"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fetched["run_count"], 2);
    assert_eq!(fetched["paused"], true);

    // 3. Manual trigger fires run #3 even when paused
    let trig: serde_json::Value = client
        .post(format!("{base}/admin/v1/schedules/heartbeat-agent/trigger"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(trig["run_number"], 3);
    assert!(trig["event_id"].as_str().unwrap().ends_with("-run-3"));

    // 4. Verify target stream received all 3 events
    let events = srv
        .broker
        .read_events("default", "agent.heartbeats", 1, 10)
        .await
        .unwrap();
    assert_eq!(events.len(), 3);

    // 5. List, pause, resume, delete
    let listed: serde_json::Value = client
        .get(format!("{base}/admin/v1/schedules?namespace=default"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["schedules"].as_array().unwrap().len(), 1);

    let resumed: serde_json::Value = client
        .post(format!("{base}/admin/v1/schedules/heartbeat-agent/resume"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resumed["paused"], false);

    let paused: serde_json::Value = client
        .post(format!("{base}/admin/v1/schedules/heartbeat-agent/pause"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(paused["paused"], true);

    let deleted: serde_json::Value = client
        .delete(format!("{base}/admin/v1/schedules/heartbeat-agent"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(deleted["deleted"], true);

    // 6. Audit stream `_sys.timers` captured lifecycle events
    let audits = srv
        .broker
        .read_events("default", TIMERS_AUDIT_STREAM, 1, 20)
        .await
        .unwrap();
    assert!(audits.len() >= 6);

    let _ = tx.send(());
    let _ = srv.handle.await;
}
