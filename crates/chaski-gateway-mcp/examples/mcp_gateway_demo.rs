//! Runnable Phase 5 sample: Native MCP `2026-07-28` Server & Proxy Gateway.
//!
//! Run with:
//! `cargo run -p chaski-gateway-mcp --example mcp_gateway_demo`

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::collections::BTreeMap;
use std::sync::Arc;

use chaski_agents::{AgentRegistry, RoutingStrategy, TaskManager};
use chaski_core::Broker;
use chaski_gateway_mcp::{
    JsonRpcRequest, MCP_AUDIT_STREAM, MCP_PROTOCOL_VERSION, McpAuditRecord, McpGateway, McpTool,
    MockUpstreamTransport, RequestContext, ToolCallResult, UpstreamServerConfig,
};
use chaski_log::StreamConfig;
use chaski_schema::SchemaRegistry;
use serde_json::{Value, json};
use tempfile::tempdir;

fn rpc(id: u64, method: &str, params: Option<Value>) -> JsonRpcRequest {
    JsonRpcRequest {
        jsonrpc: "2.0".to_owned(),
        id: Some(json!(id)),
        method: method.to_owned(),
        params,
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let broker = Broker::open(dir.path())?;
    let schemas = Arc::new(SchemaRegistry::open(&dir.path().join("schemas.redb"))?);
    let agents = Arc::new(AgentRegistry::new());
    let tasks = Arc::new(TaskManager::new());

    let mut cfg = StreamConfig::new("default", "support.tickets");
    cfg.schemaless = true;
    broker.create_stream(cfg)?;

    let gateway = McpGateway::new(
        Arc::clone(&broker),
        Arc::clone(&schemas),
        Arc::clone(&agents),
        Arc::clone(&tasks),
    );

    // 1. Discover MCP 2026-07-28 capabilities
    let ctx = RequestContext::for_agent("triage-agent", "default");
    let disc = gateway
        .handle_rpc(ctx.clone(), rpc(1, "server/discover", None))
        .await;
    println!(
        "1. server/discover -> versions={}",
        disc.result.as_ref().unwrap()["supportedVersions"]
    );

    // 2. Register an external MCP server ("crm") into the MCP Proxy
    let crm_tools = vec![McpTool {
        name: "lookup_customer".to_owned(),
        description: "Look up customer tier and SLA by email".to_owned(),
        input_schema: json!({
            "type": "object",
            "required": ["email"],
            "properties": { "email": { "type": "string" } }
        }),
        annotations: BTreeMap::new(),
    }];
    let crm_transport = Arc::new(MockUpstreamTransport::new(
        crm_tools,
        Arc::new(|_tool, args| {
            let email = args["email"].as_str().unwrap_or("unknown");
            Ok(ToolCallResult::ok_json(json!({
                "email": email,
                "tier": "enterprise",
                "sla_minutes": 15
            })))
        }),
    ));

    let summary = gateway
        .register_upstream_with_transport(
            UpstreamServerConfig {
                name: "crm".to_owned(),
                endpoint: "https://mcp.crm.example.com/mcp".to_owned(),
                namespace: "default".to_owned(),
                auth_header: "Authorization".to_owned(),
                auth_token: Some("Bearer crm-secret-token".to_owned()),
                allowed_agents: vec!["triage-agent".to_owned()],
                allowed_tools: vec![],
                rate_limit_rpm: 10,
                timeout_ms: 5_000,
                allow_private_urls: false,
            },
            crm_transport,
        )
        .await?;
    println!(
        "2. Registered upstream MCP server '{}' -> bridged into AgentRegistry as '{}'",
        summary.name, summary.bridged_agent_id
    );

    let routed = agents
        .route_capability(
            "default",
            "mcp.crm.lookup_customer",
            None,
            RoutingStrategy::LeastLoaded,
        )
        .await?;
    println!(
        "   AgentRegistry routed capability 'mcp.crm.lookup_customer' -> {}",
        routed.agent_id
    );

    // 3. Call proxied tool through MCP Gateway
    let crm_resp = gateway
        .handle_rpc(
            ctx.clone(),
            rpc(
                2,
                "tools/call",
                Some(json!({
                    "name": "crm__lookup_customer",
                    "arguments": { "email": "cto@acme.io" },
                    "_meta": {
                        "io.modelcontextprotocol/protocolVersion": MCP_PROTOCOL_VERSION
                    }
                })),
            ),
        )
        .await;
    println!(
        "3. Proxied tool crm__lookup_customer -> {}",
        crm_resp.result.unwrap()["structuredContent"]
    );

    // 4. Call built-in broker tool `chaski_publish`
    let pub_resp = gateway
        .handle_rpc(
            ctx.clone(),
            rpc(
                3,
                "tools/call",
                Some(json!({
                    "name": "chaski_publish",
                    "arguments": {
                        "stream": "support.tickets",
                        "event_type": "ticket.triaged",
                        "payload": { "customer": "cto@acme.io", "priority": "P0" }
                    }
                })),
            ),
        )
        .await;
    println!(
        "4. Built-in chaski_publish -> {}",
        pub_resp.result.unwrap()["structuredContent"]
    );

    // 5. Unauthorized agent is blocked by per-agent allowlist
    let guest_ctx = RequestContext::for_agent("untrusted-guest", "default");
    let blocked = gateway
        .handle_rpc(
            guest_ctx,
            rpc(
                4,
                "tools/call",
                Some(json!({
                    "name": "crm__lookup_customer",
                    "arguments": { "email": "cto@acme.io" }
                })),
            ),
        )
        .await;
    println!(
        "5. Unauthorized agent blocked -> code={} msg={}",
        blocked.error.as_ref().unwrap().code,
        blocked.error.as_ref().unwrap().message
    );

    // 6. Inspect `_sys.audit.mcp` audit trail
    let audits = broker
        .read_events("default", MCP_AUDIT_STREAM, 1, 20)
        .await?;
    println!("6. _sys.audit.mcp recorded {} audit events:", audits.len());
    for delivery in audits {
        let env = delivery.event.unwrap();
        let rec: McpAuditRecord = serde_json::from_slice(&env.payload)?;
        println!(
            "   seq={} agent={} tool={} upstream={} status={} args_sha256={}..",
            delivery.sequence,
            rec.agent_id,
            rec.tool_name,
            rec.upstream_server,
            rec.status,
            &rec.args_sha256[..12]
        );
    }

    Ok(())
}
