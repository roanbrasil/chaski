//! E2E tests for Agentic Evaluation & Regression Replay Harness (`#96`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;

#[tokio::test]
async fn eval_harness_detects_semantic_drift_and_gates_release() {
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

    for name in [
        "triage.baseline",
        "triage.candidate.v2",
        "triage.candidate.v3",
    ] {
        let res = client
            .post(format!("{base}/admin/v1/streams"))
            .json(&serde_json::json!({
                "namespace": "default",
                "name": name,
                "partitions": 1,
                "schemaless": true
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 201);
    }

    let empty = client.post(format!("{base}/admin/v1/evals/compare"))
        .json(&serde_json::json!({"baseline_stream":"triage.baseline","candidate_stream":"triage.candidate.v2"}))
        .send().await.unwrap();
    assert_eq!(empty.status(), 400);

    // 4 baseline cases (c1..c4)
    let baseline = [
        ("c1", "billing", "high"),
        ("c2", "technical", "low"),
        ("c3", "billing", "high"),
        ("c4", "other", "low"),
    ];
    for (cid, cat, sev) in baseline {
        let res = client
            .post(format!(
                "{base}/v1/namespaces/default/streams/triage.baseline/events"
            ))
            .json(&serde_json::json!({
                "source": "agent://triage-v1",
                "type": "case.classified",
                "correlation_id": cid,
                "payload": { "category": cat, "severity": sev, "latency_ms": 120 }
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 202);
    }

    // Candidate v2: c3 drifted from billing -> technical (regression!)
    let cand_v2 = [
        ("c1", "billing", "high"),
        ("c2", "technical", "low"),
        ("c3", "technical", "high"),
        ("c4", "other", "low"),
    ];
    for (cid, cat, sev) in cand_v2 {
        let res = client
            .post(format!(
                "{base}/v1/namespaces/default/streams/triage.candidate.v2/events"
            ))
            .json(&serde_json::json!({
                "source": "agent://triage-v2",
                "type": "case.classified",
                "correlation_id": cid,
                "payload": { "category": cat, "severity": sev, "latency_ms": 95 }
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 202);
    }

    // Candidate v3: matches baseline (only latency_ms differs, which is ignored)
    for (cid, cat, sev) in baseline {
        let res = client
            .post(format!(
                "{base}/v1/namespaces/default/streams/triage.candidate.v3/events"
            ))
            .json(&serde_json::json!({
                "source": "agent://triage-v3",
                "type": "case.classified",
                "correlation_id": cid,
                "payload": { "category": cat, "severity": sev, "latency_ms": 80 }
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 202);
    }

    // 1. Run eval against regressed candidate v2 -> gate MUST FAIL (3/4 = 0.75 < 0.90)
    let rep_v2: serde_json::Value = client
        .post(format!("{base}/admin/v1/evals/compare"))
        .json(&serde_json::json!({
            "name": "triage-v2-regression-check",
            "baseline_stream": "triage.baseline",
            "candidate_stream": "triage.candidate.v2",
            "event_type": "case.classified",
            "ignore_fields": ["latency_ms"],
            "min_pass_rate": 0.9
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    assert_eq!(rep_v2["total_cases"], 4);
    assert_eq!(rep_v2["matched_cases"], 3);
    assert_eq!(rep_v2["drifted_cases"], 1);
    assert_eq!(rep_v2["gate_passed"], false);
    assert_eq!(rep_v2["drifts"][0]["case_key"], "c3");
    assert_eq!(
        rep_v2["drifts"][0]["changed_fields"][0]["field"],
        "category"
    );
    assert_eq!(
        rep_v2["drifts"][0]["changed_fields"][0]["baseline"],
        "billing"
    );
    assert_eq!(
        rep_v2["drifts"][0]["changed_fields"][0]["candidate"],
        "technical"
    );

    // 2. Run eval against clean candidate v3 -> gate PASSES (4/4 = 1.0)
    let rep_v3: serde_json::Value = client
        .post(format!("{base}/admin/v1/evals/compare"))
        .json(&serde_json::json!({
            "name": "triage-v3-release-gate",
            "baseline_stream": "triage.baseline",
            "candidate_stream": "triage.candidate.v3",
            "event_type": "case.classified",
            "ignore_fields": ["latency_ms"],
            "min_pass_rate": 0.95
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    assert_eq!(rep_v3["total_cases"], 4);
    assert_eq!(rep_v3["matched_cases"], 4);
    assert_eq!(rep_v3["drifted_cases"], 0);
    assert_eq!(rep_v3["gate_passed"], true);

    // 3. History endpoint returns both eval runs persisted in `_sys.evals`
    let hist: serde_json::Value = client
        .get(format!("{base}/admin/v1/evals/history"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hist["count"], 2);

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
