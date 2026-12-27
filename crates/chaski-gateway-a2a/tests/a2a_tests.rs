#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::collections::BTreeMap;
use std::sync::Arc;

use chaski_agents::{AgentCard, AgentRegistry, CapabilitySpec, TaskManager};
use chaski_core::{Broker, now_ns};
use chaski_gateway_a2a::{
    A2A_AUDIT_STREAM, A2A_PROTOCOL_VERSION, A2aAgentCard, A2aCapabilities, A2aGateway, A2aMessage,
    A2aPart, A2aRpcRequest, A2aSkill, A2aTask, A2aTaskState, A2aTaskStatus, MockA2aTransport,
    PushNotificationConfig, RemoteA2aConfig, SendMessageParams, validate_a2a_url,
};
use serde_json::{Value, json};
use tempfile::tempdir;

fn setup() -> (
    tempfile::TempDir,
    Arc<Broker>,
    Arc<AgentRegistry>,
    Arc<TaskManager>,
    A2aGateway,
) {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let agents = Arc::new(AgentRegistry::new());
    let tasks = Arc::new(TaskManager::new());
    let gw = A2aGateway::new(Arc::clone(&broker), Arc::clone(&agents), Arc::clone(&tasks));
    (dir, broker, agents, tasks, gw)
}

#[test]
fn ssrf_guard_blocks_private_and_metadata_urls() {
    assert!(validate_a2a_url("http://127.0.0.1:9000/hook", false).is_err());
    assert!(validate_a2a_url("http://169.254.169.254/latest/meta-data", false).is_err());
    assert!(validate_a2a_url("http://10.1.2.3/hook", false).is_err());
    assert!(validate_a2a_url("http://localhost/a2a", false).is_err());
    assert!(validate_a2a_url("ftp://example.com/a2a", false).is_err());

    assert!(validate_a2a_url("https://partner.example.com/a2a", false).is_ok());
    assert!(validate_a2a_url("http://127.0.0.1:9000/hook", true).is_ok());
}

#[tokio::test]
async fn signed_agent_card_local_rpc_lifecycle_and_ssrf_push_guard() {
    let (_dir, broker, agents, _tasks, gw) = setup();

    agents
        .register(AgentCard {
            agent_id: "invoice-auditor".to_owned(),
            namespace: "default".to_owned(),
            name: "Invoice Auditor".to_owned(),
            version: "1.0.0".to_owned(),
            model: "claude-sonnet-4".to_owned(),
            capabilities: vec![CapabilitySpec {
                name: "invoice.audit".to_owned(),
                description: "Audits invoices for policy compliance".to_owned(),
                input_schema_id: 0,
                output_schema_id: 0,
            }],
            max_concurrency: 4,
            in_flight: 0,
            heartbeat_ttl_ms: 0,
            last_heartbeat_ns: now_ns(),
            metadata: BTreeMap::new(),
        })
        .await
        .unwrap();

    let secret = b"chaski-signing-secret-v1";
    gw.set_card_signing_key("key-2026", secret.to_vec()).await;

    let mut card = gw.agent_card("https://broker.example.com").await;
    assert_eq!(card.protocol_version, A2A_PROTOCOL_VERSION);
    assert_eq!(card.skills.len(), 1);
    assert_eq!(card.skills[0].id, "invoice.audit");
    assert!(card.verify_hs256(secret));
    assert!(!card.verify_hs256(b"wrong-secret"));

    // Tampering invalidates the signature.
    card.name = "Tampered Broker".to_owned();
    assert!(!card.verify_hs256(secret));

    // JSON-RPC message/send -> creates task & transitions to WORKING (matched agent).
    let send_resp = gw
        .handle_rpc(A2aRpcRequest {
            jsonrpc: "2.0".to_owned(),
            id: Some(json!(1)),
            method: "message/send".to_owned(),
            params: Some(json!({
                "skill": "invoice.audit",
                "message": {
                    "role": "user",
                    "parts": [{ "text": "Audit INV-991" }]
                }
            })),
        })
        .await;
    assert!(send_resp.error.is_none());
    let task: A2aTask = serde_json::from_value(send_resp.result.unwrap()).unwrap();
    assert_eq!(task.status.state, A2aTaskState::Working);
    assert_eq!(
        task.metadata.get("assignedAgentId").and_then(Value::as_str),
        Some("invoice-auditor")
    );

    // Push config with cloud metadata IP is rejected by SSRF guard.
    let ssrf_err = gw
        .set_push_notification_config(
            &task.id,
            PushNotificationConfig {
                url: "http://169.254.169.254/hook".to_owned(),
                token: None,
                allow_private_urls: false,
            },
        )
        .await;
    assert!(ssrf_err.is_err());

    // Cancel task via JSON-RPC.
    let cancel_resp = gw
        .handle_rpc(A2aRpcRequest {
            jsonrpc: "2.0".to_owned(),
            id: Some(json!(2)),
            method: "tasks/cancel".to_owned(),
            params: Some(json!({ "id": task.id, "reason": "caller aborted" })),
        })
        .await;
    let canceled: A2aTask = serde_json::from_value(cancel_resp.result.unwrap()).unwrap();
    assert_eq!(canceled.status.state, A2aTaskState::Canceled);

    // Verify `_sys.audit.a2a` recorded send + cancel.
    let audits = broker
        .read_events("default", A2A_AUDIT_STREAM, 1, 20)
        .await
        .unwrap();
    assert_eq!(audits.len(), 2);
}

#[tokio::test]
async fn a2a_client_federation_bridges_and_delegates_tasks() {
    let (_dir, _broker, agents, _tasks, gw) = setup();

    let remote_card = A2aAgentCard {
        protocol_version: A2A_PROTOCOL_VERSION.to_owned(),
        name: "Partner Legal Agent".to_owned(),
        description: "External contract reviewer".to_owned(),
        version: "2.0.0".to_owned(),
        supported_interfaces: vec![],
        capabilities: A2aCapabilities {
            streaming: false,
            push_notifications: false,
            state_transition_history: true,
        },
        skills: vec![A2aSkill {
            id: "contract.review".to_owned(),
            name: "Contract Review".to_owned(),
            description: "Reviews NDAs and MSAs".to_owned(),
            tags: vec!["legal".to_owned()],
        }],
        signatures: vec![],
    };

    let transport = Arc::new(MockA2aTransport::new(
        remote_card,
        Arc::new(|params| {
            Ok(A2aTask {
                id: "remote-task-77".to_owned(),
                context_id: params.namespace.unwrap_or_else(|| "default".to_owned()),
                status: A2aTaskStatus {
                    state: A2aTaskState::Completed,
                    message: Some(A2aMessage {
                        role: "agent".to_owned(),
                        parts: vec![A2aPart::text("NDA approved with zero redlines")],
                        message_id: None,
                        task_id: Some("remote-task-77".to_owned()),
                        context_id: None,
                        metadata: BTreeMap::new(),
                    }),
                    timestamp_ns: now_ns(),
                },
                artifacts: vec![],
                metadata: BTreeMap::new(),
            })
        }),
    ));

    let summary = gw
        .register_remote_with_transport(
            RemoteA2aConfig {
                name: "legal".to_owned(),
                base_url: "https://legal.partner.example.com".to_owned(),
                namespace: "default".to_owned(),
                auth_token: Some("Bearer partner-key".to_owned()),
                timeout_ms: 5_000,
                allow_private_urls: false,
            },
            transport,
        )
        .await
        .unwrap();
    assert_eq!(summary.bridged_agent_id, "a2a-remote:legal");

    // Verify AgentRegistry knows about `a2a.legal.contract.review`.
    let registered = agents.list("default");
    assert_eq!(registered.len(), 1);
    assert_eq!(
        registered[0].capabilities[0].name,
        "a2a.legal.contract.review"
    );

    // SendMessage targeting `a2a.legal.contract.review` delegates transparently!
    let delegated = gw
        .send_message(SendMessageParams {
            message: A2aMessage {
                role: "user".to_owned(),
                parts: vec![A2aPart::text("Review attached NDA")],
                message_id: None,
                task_id: None,
                context_id: None,
                metadata: BTreeMap::new(),
            },
            skill: Some("a2a.legal.contract.review".to_owned()),
            namespace: Some("default".to_owned()),
            push_notification_config: None,
        })
        .await
        .unwrap();

    assert_eq!(delegated.id, "remote-task-77");
    assert_eq!(delegated.status.state, A2aTaskState::Completed);

    let stats = gw.stats();
    assert_eq!(stats.messages_received, 1);
    assert_eq!(stats.remote_delegations, 1);
    assert_eq!(stats.federated_agents, 1);
}
