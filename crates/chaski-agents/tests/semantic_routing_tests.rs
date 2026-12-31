//! Tests for [`CosineSemanticRouter`] and vector cosine similarity routing.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::Arc;

use chaski_agents::{
    AgentCard, AgentRegistry, CapabilitySpec, CosineSemanticRouter, SemanticRouter,
};

fn card(id: &str, cap_name: &str, desc: &str) -> AgentCard {
    AgentCard {
        agent_id: id.to_owned(),
        namespace: "default".to_owned(),
        name: id.to_owned(),
        version: "1.0.0".to_owned(),
        model: "gpt-4o-mini".to_owned(),
        capabilities: vec![CapabilitySpec {
            name: cap_name.to_owned(),
            description: desc.to_owned(),
            input_schema_id: 0,
            output_schema_id: 0,
        }],
        max_concurrency: 8,
        in_flight: 0,
        heartbeat_ttl_ms: 30_000,
        last_heartbeat_ns: 0,
        metadata: BTreeMap::new(),
    }
}

#[tokio::test]
async fn cosine_semantic_router_matches_best_agent_by_intent() {
    let router = CosineSemanticRouter::new(0.10);
    let billing = card(
        "agent-billing",
        "billing.refund",
        "Handles invoice refunds, duplicate charges, credit card billing disputes",
    );
    let devops = card(
        "agent-devops",
        "infra.k8s",
        "Restarts Kubernetes pods, investigates 500 API outages and latency spikes",
    );
    let legal = card(
        "agent-legal",
        "legal.gdpr",
        "Processes GDPR data export and privacy deletion compliance requests",
    );
    let candidates = vec![billing.clone(), devops.clone(), legal.clone()];

    assert_eq!(
        router
            .select_agent(
                "I was charged twice on my invoice, please refund",
                &candidates
            )
            .await
            .as_deref(),
        Some("agent-billing")
    );
    assert_eq!(
        router
            .select_agent("Kubernetes pod crashed causing 500 API outage", &candidates)
            .await
            .as_deref(),
        Some("agent-devops")
    );
    assert_eq!(
        router
            .select_agent("Need a GDPR privacy data export", &candidates)
            .await
            .as_deref(),
        Some("agent-legal")
    );

    // Plugged into AgentRegistry directly
    let reg = AgentRegistry::new();
    reg.set_semantic_router(Arc::new(CosineSemanticRouter::new(0.10)))
        .await;
    reg.register(billing).await.unwrap();
    reg.register(devops).await.unwrap();
    let picked = reg
        .route_semantic("default", "duplicate invoice charge refund")
        .await
        .unwrap();
    assert_eq!(picked.agent_id, "agent-billing");
}
