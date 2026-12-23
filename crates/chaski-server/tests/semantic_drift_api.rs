#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

#[tokio::test]
async fn semantic_contract_drift_api_enforces_auth_and_catches_structurally_identical_drift() {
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

    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    // Bootstrap agent API key and enable enforce mode.
    let agent_key: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .json(&json!({
            "subject": "agent:contract-governor",
            "kind": "agent",
            "namespaces": ["default"],
            "roles": ["producer", "consumer"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let _agent = agent_key["token"].as_str().unwrap().to_owned();
    let admin_key: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .json(&json!({ "subject": "human:operator", "kind": "human",
                       "namespaces": ["*"], "roles": ["admin"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // Contracts, counters and logs cover all namespaces, so agents cannot reach them.
    let admin = admin_key["token"].as_str().unwrap().to_owned();
    running
        .security
        .set_enforce_mode(true, "test")
        .await
        .unwrap();

    // 1. Fail-closed: anonymous access must be rejected with 401.
    let unauth = client
        .get(format!("{base}/v1/schemas/drift/stats"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Register v1 semantic contract for poi.status.changed.
    let reg_v1 = client
        .post(format!("{base}/v1/schemas/drift/contracts"))
        .bearer_auth(&admin)
        .json(&json!({
            "subject": "poi.status.changed",
            "version": 1,
            "structural_schema_fingerprint": "sha256:poi-status-v1",
            "policy_version": "gov-1",
            "fields": {
                "status": {
                    "field_path": "status",
                    "business_meaning": "Establishment physically operating",
                    "meaning_embedding": [1.0, 0.0, 0.0],
                    "enum_meanings": {
                        "ACTIVE": "Establishment operating"
                    }
                },
                "confidence": {
                    "field_path": "confidence",
                    "business_meaning": "Confidence in geographic coordinates",
                    "meaning_embedding": [0.0, 1.0, 0.0],
                    "unit": "probability_0_to_1",
                    "expected_range": [0.0, 1.0]
                }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(reg_v1.status(), StatusCode::CREATED);

    // 3. Register v2 with IDENTICAL structural schema fingerprint, but breaking semantic drift.
    let reg_v2: Value = client
        .post(format!("{base}/v1/schemas/drift/contracts"))
        .bearer_auth(&admin)
        .json(&json!({
            "subject": "poi.status.changed",
            "version": 2,
            "structural_schema_fingerprint": "sha256:poi-status-v1",
            "policy_version": "gov-1",
            "fields": {
                "status": {
                    "field_path": "status",
                    "business_meaning": "CRM record enabled",
                    "meaning_embedding": [0.1, 0.0, 0.99],
                    "enum_meanings": {
                        "ACTIVE": "Record enabled in CRM"
                    }
                },
                "confidence": {
                    "field_path": "confidence",
                    "business_meaning": "Confidence in category classification",
                    "meaning_embedding": [0.0, 0.2, 0.98],
                    "unit": "percentage_0_to_100",
                    "expected_range": [0.0, 100.0]
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(reg_v2["drift_report"]["structurally_identical"], true);
    assert_eq!(reg_v2["drift_report"]["breaking_semantic_drift"], true);
    assert_eq!(reg_v2["drift_report"]["max_severity"], "critical");

    // 4. Observe runtime payload violating range & enum vocabulary.
    let obs: Value = client
        .post(format!("{base}/v1/schemas/drift/observe"))
        .bearer_auth(&admin)
        .json(&json!({
            "subject": "poi.status.changed",
            "payload": { "status": "SUSPENDED_UNKNOWN", "confidence": 135.0 }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(obs["drift_detected"], true);
    assert_eq!(obs["findings"].as_array().unwrap().len(), 2);

    // 5. Verify stats and contract history.
    let stats: Value = client
        .get(format!("{base}/v1/schemas/drift/stats"))
        .bearer_auth(&admin)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["contracts_registered"], 2);
    assert_eq!(stats["breaking_drifts_detected"], 1);
    assert_eq!(stats["runtime_drifts_detected"], 1);

    let history: Value = client
        .get(format!(
            "{base}/v1/schemas/drift/contracts/poi.status.changed"
        ))
        .bearer_auth(&admin)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(history.as_array().unwrap().len(), 2);

    let _ = tx.send(());
}
