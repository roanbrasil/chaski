//! Runnable Phase 6 sample: Native A2A `v1.0` Server & Client Federation Gateway.
//!
//! Run with:
//! `cargo run -p chaski-gateway-a2a --example a2a_federation_demo`

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::collections::BTreeMap;
use std::sync::Arc;

use chaski_agents::{AgentCard, AgentRegistry, CapabilitySpec, TaskManager};
use chaski_core::{Broker, now_ns};
use chaski_gateway_a2a::{
    A2A_AUDIT_STREAM, A2A_PROTOCOL_VERSION, A2aAgentCard, A2aCapabilities, A2aGateway, A2aMessage,
    A2aPart, A2aSkill, A2aTask, A2aTaskState, A2aTaskStatus, MockA2aTransport, RemoteA2aConfig,
    SendMessageParams,
};
use tempfile::tempdir;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let broker = Broker::open(dir.path())?;
    let agents = Arc::new(AgentRegistry::new());
    let tasks = Arc::new(TaskManager::new());
    let gateway = A2aGateway::new(Arc::clone(&broker), Arc::clone(&agents), Arc::clone(&tasks));

    // 1. Register a local Chaski agent and sign the A2A v1.0 Agent Card
    agents
        .register(AgentCard {
            agent_id: "risk-scorer".to_owned(),
            namespace: "default".to_owned(),
            name: "Risk Scorer".to_owned(),
            version: "1.0.0".to_owned(),
            model: "llama3.3:70b".to_owned(),
            capabilities: vec![CapabilitySpec {
                name: "risk.score".to_owned(),
                description: "Scores transaction fraud risk".to_owned(),
                input_schema_id: 0,
                output_schema_id: 0,
            }],
            max_concurrency: 8,
            in_flight: 0,
            heartbeat_ttl_ms: 0,
            last_heartbeat_ns: now_ns(),
            metadata: BTreeMap::new(),
        })
        .await?;

    let secret = b"demo-a2a-jws-secret";
    gateway
        .set_card_signing_key("chaski-k1", secret.to_vec())
        .await;

    // 2. Federate an external partner A2A v1.0 agent ("kyc-partner")
    let partner_card = A2aAgentCard {
        protocol_version: A2A_PROTOCOL_VERSION.to_owned(),
        name: "Partner KYC Verifier".to_owned(),
        description: "External identity verification agent".to_owned(),
        version: "1.2.0".to_owned(),
        supported_interfaces: vec![],
        capabilities: A2aCapabilities {
            streaming: true,
            push_notifications: false,
            state_transition_history: true,
        },
        skills: vec![A2aSkill {
            id: "identity.verify".to_owned(),
            name: "Identity Verify".to_owned(),
            description: "Verifies customer KYC documents".to_owned(),
            tags: vec!["kyc".to_owned()],
        }],
        signatures: vec![],
    };

    let partner_transport = Arc::new(MockA2aTransport::new(
        partner_card,
        Arc::new(|_params| {
            Ok(A2aTask {
                id: "partner-kyc-9001".to_owned(),
                context_id: "default".to_owned(),
                status: A2aTaskStatus {
                    state: A2aTaskState::Completed,
                    message: Some(A2aMessage {
                        role: "agent".to_owned(),
                        parts: vec![A2aPart::text("KYC status: VERIFIED (tier-2)")],
                        message_id: None,
                        task_id: Some("partner-kyc-9001".to_owned()),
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

    let summary = gateway
        .register_remote_with_transport(
            RemoteA2aConfig {
                name: "kyc".to_owned(),
                base_url: "https://kyc.partner.example.com".to_owned(),
                namespace: "default".to_owned(),
                auth_token: Some("Bearer partner-secret".to_owned()),
                timeout_ms: 5_000,
                allow_private_urls: false,
            },
            partner_transport,
        )
        .await?;

    let card = gateway.agent_card("https://broker.acme.io").await;
    println!(
        "1. Signed A2A v{} Agent Card -> {} skills, signature valid={}",
        card.protocol_version,
        card.skills.len(),
        card.verify_hs256(secret)
    );
    println!(
        "2. Federated remote A2A agent '{}' -> bridged as '{}'",
        summary.name, summary.bridged_agent_id
    );

    // 3. Dispatch local A2A task (`risk.score`)
    let local_task = gateway
        .send_message(SendMessageParams {
            message: A2aMessage {
                role: "user".to_owned(),
                parts: vec![A2aPart::text("Score tx-551 for $4200")],
                message_id: None,
                task_id: None,
                context_id: None,
                metadata: BTreeMap::new(),
            },
            skill: Some("risk.score".to_owned()),
            namespace: Some("default".to_owned()),
            push_notification_config: None,
        })
        .await?;
    println!(
        "3. Local A2A task {} -> state={:?}, assigned={:?}",
        local_task.id,
        local_task.status.state,
        local_task.metadata.get("assignedAgentId")
    );

    // 4. Transparently delegate federated A2A task (`a2a.kyc.identity.verify`)
    let remote_task = gateway
        .send_message(SendMessageParams {
            message: A2aMessage {
                role: "user".to_owned(),
                parts: vec![A2aPart::text("Verify customer cust-882")],
                message_id: None,
                task_id: None,
                context_id: None,
                metadata: BTreeMap::new(),
            },
            skill: Some("a2a.kyc.identity.verify".to_owned()),
            namespace: Some("default".to_owned()),
            push_notification_config: None,
        })
        .await?;
    println!(
        "4. Delegated remote A2A task {} -> state={:?}",
        remote_task.id, remote_task.status.state
    );

    // 5. Inspect `_sys.audit.a2a`
    let audits = broker
        .read_events("default", A2A_AUDIT_STREAM, 1, 20)
        .await?;
    println!("5. _sys.audit.a2a recorded {} audit events", audits.len());

    Ok(())
}
