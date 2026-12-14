//! Full integrated E2E test validating the EDAA Support-Triage Reference Example (`#109`):
//! Schema Reflection Loop + Two-Phase Budget Guard + Event-Sourced Saga + Eval Drift Gate.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;

#[tokio::test]
async fn edaa_support_triage_full_lifecycle_e2e() {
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

    // 1. Schema-enforced stream + Reflection Policy
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/streams"))
            .json(&serde_json::json!({
                "namespace": "default",
                "name": "cases.classified",
                "schemaless": false
            }))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    let schema_str = serde_json::json!({
        "type": "object",
        "required": ["case_id", "category", "severity"],
        "properties": {
            "case_id": { "type": "string" },
            "category": { "type": "string" },
            "severity": { "type": "string" }
        }
    })
    .to_string();
    assert_eq!(
        client
            .post(format!("{base}/subjects/cases.classified-value/versions"))
            .json(&serde_json::json!({ "schemaType": "JSON", "schema": schema_str }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/reflection/policies"))
            .json(&serde_json::json!({
                "source_stream": "cases.classified",
                "repair_stream": "cases.repair",
                "max_repair_attempts": 2
            }))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );

    // Malformed -> 422 + repair event
    let bad = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/cases.classified/events"
        ))
        .json(&serde_json::json!({
            "type": "case.classified",
            "correlation_id": "c1",
            "payload": { "case_id": "c1", "category": "billing" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 422);

    // Fixed -> 202
    let good = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/cases.classified/events"
        ))
        .json(&serde_json::json!({
            "type": "case.classified",
            "correlation_id": "c1",
            "payload": { "case_id": "c1", "category": "billing", "severity": "high" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(good.status(), 202);

    // 2. Two-Phase Budget Guard
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/budgets"))
            .json(&serde_json::json!({
                "budget_id": "triage-tenant",
                "max_usd": 1.0,
                "max_tokens": 1000
            }))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/budgets/triage-tenant/reserve"))
            .json(&serde_json::json!({
                "reservation_id": "llm-1",
                "estimated_usd": 0.6,
                "estimated_tokens": 600
            }))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/budgets/triage-tenant/reserve"))
            .json(&serde_json::json!({
                "reservation_id": "llm-2",
                "estimated_usd": 0.6,
                "estimated_tokens": 600
            }))
            .send()
            .await
            .unwrap()
            .status(),
        402
    );
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/budgets/triage-tenant/settle"))
            .json(&serde_json::json!({
                "reservation_id": "llm-1",
                "actual_usd": 0.18,
                "actual_tokens": 180
            }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    // 3. Saga with reverse compensation
    let saga: serde_json::Value = client
        .post(format!("{base}/admin/v1/sagas"))
        .json(&serde_json::json!({
            "name": "refund_saga_c1",
            "steps": [
                { "name": "lookup_invoice", "action": "billing.lookup_invoice" },
                { "name": "issue_refund", "action": "billing.issue_refund", "compensation": "billing.reverse_refund" },
                { "name": "send_reply", "action": "comms.send_reply" }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sid = saga["id"].as_str().unwrap();
    let _ = client
        .post(format!(
            "{base}/admin/v1/sagas/{sid}/step/lookup_invoice/complete"
        ))
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    let _ = client
        .post(format!(
            "{base}/admin/v1/sagas/{sid}/step/issue_refund/complete"
        ))
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    let _ = client
        .post(format!("{base}/admin/v1/sagas/{sid}/step/send_reply/fail"))
        .json(&serde_json::json!({ "reason": "SMTP bounce" }))
        .send()
        .await
        .unwrap();
    let comp: serde_json::Value = client
        .post(format!(
            "{base}/admin/v1/sagas/{sid}/compensate/issue_refund/complete"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(comp["status"], "compensated");

    // 4. Eval Drift Gate
    for st in ["cases.baseline", "cases.candidate"] {
        let _ = client
            .post(format!("{base}/admin/v1/streams"))
            .json(&serde_json::json!({ "name": st }))
            .send()
            .await
            .unwrap();
    }
    for (cid, cat) in [("c1", "billing"), ("c2", "technical"), ("c3", "billing")] {
        let _ = client
            .post(format!(
                "{base}/v1/namespaces/default/streams/cases.baseline/events"
            ))
            .json(&serde_json::json!({
                "type": "case.classified",
                "correlation_id": cid,
                "payload": { "category": cat }
            }))
            .send()
            .await
            .unwrap();
    }
    for (cid, cat) in [("c1", "billing"), ("c2", "technical"), ("c3", "technical")] {
        let _ = client
            .post(format!(
                "{base}/v1/namespaces/default/streams/cases.candidate/events"
            ))
            .json(&serde_json::json!({
                "type": "case.classified",
                "correlation_id": cid,
                "payload": { "category": cat }
            }))
            .send()
            .await
            .unwrap();
    }
    let report: serde_json::Value = client
        .post(format!("{base}/admin/v1/evals/compare"))
        .json(&serde_json::json!({
            "baseline_stream": "cases.baseline",
            "candidate_stream": "cases.candidate",
            "event_type": "case.classified",
            "min_pass_rate": 0.95
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(report["drifted_cases"], 1);
    assert_eq!(report["gate_passed"], false);

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
