#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::collections::BTreeMap;
use std::sync::Arc;

use chaski_agents::{AgentRegistry, TaskManager};
use chaski_core::Broker;
use chaski_gateway_mcp::{
    JsonRpcRequest, MCP_AUDIT_STREAM, MCP_COMPAT_PROTOCOL_VERSION, MCP_PROTOCOL_VERSION,
    McpAuditRecord, McpGateway, McpTool, MockUpstreamTransport, RequestContext, ToolCallResult,
    UpstreamServerConfig, validate_upstream_url,
};
use chaski_log::StreamConfig;
use chaski_schema::{ContractMetadata, SchemaRegistry, SchemaType};
use serde_json::{Value, json};
use tempfile::tempdir;

fn setup_gateway() -> (
    tempfile::TempDir,
    Arc<Broker>,
    Arc<SchemaRegistry>,
    Arc<AgentRegistry>,
    Arc<TaskManager>,
    McpGateway,
) {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let schemas = Arc::new(SchemaRegistry::open(&dir.path().join("schemas.redb")).unwrap());
    let agents = Arc::new(AgentRegistry::new());
    let tasks = Arc::new(TaskManager::new());
    let gateway = McpGateway::new(
        Arc::clone(&broker),
        Arc::clone(&schemas),
        Arc::clone(&agents),
        Arc::clone(&tasks),
    );
    (dir, broker, schemas, agents, tasks, gateway)
}

fn rpc(method: &str, params: Option<Value>) -> JsonRpcRequest {
    JsonRpcRequest {
        jsonrpc: "2.0".to_owned(),
        id: Some(json!(1)),
        method: method.to_owned(),
        params,
    }
}

#[test]
fn ssrf_guard_blocks_private_and_metadata_endpoints() {
    assert!(validate_upstream_url("http://127.0.0.1:8080/mcp", false).is_err());
    assert!(validate_upstream_url("http://localhost:3000/mcp", false).is_err());
    assert!(validate_upstream_url("http://169.254.169.254/latest/meta-data", false).is_err());
    assert!(validate_upstream_url("http://10.0.0.5/mcp", false).is_err());
    assert!(validate_upstream_url("http://192.168.1.10/mcp", false).is_err());
    assert!(validate_upstream_url("http://[::1]:8080/mcp", false).is_err());
    assert!(validate_upstream_url("file:///etc/passwd", false).is_err());

    assert!(validate_upstream_url("https://mcp.example.com/v1/mcp", false).is_ok());
    assert!(validate_upstream_url("http://127.0.0.1:8080/mcp", true).is_ok());
}

#[tokio::test]
async fn mcp_discover_compat_builtin_tools_and_resources() {
    let (_dir, broker, schemas, _agents, tasks, gateway) = setup_gateway();

    // Wire schema validator to broker.
    let validator: Arc<dyn chaski_core::SchemaValidator> = schemas.clone();
    broker.set_schema_validator(validator).await;

    let mut cfg = StreamConfig::new("default", "orders");
    cfg.schemaless = true;
    broker.create_stream(cfg).unwrap();

    schemas
        .register(
            "orders-value",
            SchemaType::Json,
            r#"{"type":"object","required":["order_id"],"properties":{"order_id":{"type":"string"}}}"#,
            vec![],
            ContractMetadata::default(),
        )
        .unwrap();

    let task = tasks
        .submit_task(
            "default",
            "audit_order",
            Some("agent-a".to_owned()),
            None,
            json!({"id": "ord-1"}),
            0,
        )
        .await
        .unwrap();

    let ctx = RequestContext::for_agent("claude-agent", "default");

    // 1. MCP 2026-07-28 server/discover
    let disc = gateway
        .handle_rpc(ctx.clone(), rpc("server/discover", None))
        .await;
    assert!(disc.error.is_none());
    let versions = disc.result.unwrap()["supportedVersions"].clone();
    assert_eq!(versions[0], MCP_PROTOCOL_VERSION);
    assert_eq!(versions[1], MCP_COMPAT_PROTOCOL_VERSION);

    // 2. MCP 2025-11-25 compat initialize
    let init = gateway
        .handle_rpc(ctx.clone(), rpc("initialize", Some(json!({}))))
        .await;
    assert_eq!(
        init.result.unwrap()["protocolVersion"],
        MCP_COMPAT_PROTOCOL_VERSION
    );

    // 3. tools/call -> chaski_publish
    let pub_resp = gateway
        .handle_rpc(
            ctx.clone(),
            rpc(
                "tools/call",
                Some(json!({
                    "name": "chaski_publish",
                    "arguments": {
                        "stream": "orders",
                        "event_type": "order.created",
                        "payload": { "order_id": "ord-42" }
                    },
                    "_meta": {
                        "io.modelcontextprotocol/protocolVersion": MCP_PROTOCOL_VERSION
                    }
                })),
            ),
        )
        .await;
    assert!(pub_resp.error.is_none(), "err: {:?}", pub_resp.error);
    let seq = pub_resp.result.unwrap()["structuredContent"]["sequence"]
        .as_u64()
        .unwrap();
    assert_eq!(seq, 1);

    // 4. tools/call -> chaski_get_schema
    let schema_resp = gateway
        .handle_rpc(
            ctx.clone(),
            rpc(
                "tools/call",
                Some(json!({
                    "name": "chaski_get_schema",
                    "arguments": { "subject": "orders-value" }
                })),
            ),
        )
        .await;
    assert_eq!(
        schema_resp.result.unwrap()["structuredContent"]["subject"],
        "orders-value"
    );

    // 5. io.modelcontextprotocol/tasks -> tasks/get
    let task_resp = gateway
        .handle_rpc(
            ctx.clone(),
            rpc("tasks/get", Some(json!({ "taskId": task.task_id }))),
        )
        .await;
    assert_eq!(task_resp.result.unwrap()["task_id"], task.task_id);

    // 6. resources/list & resources/read
    let res_list = gateway
        .handle_rpc(ctx.clone(), rpc("resources/list", None))
        .await;
    let uris: Vec<String> = res_list.result.unwrap()["resources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["uri"].as_str().unwrap().to_owned())
        .collect();
    assert!(uris.contains(&"chaski://streams/default/orders".to_owned()));
    assert!(uris.contains(&"chaski://schemas/orders-value".to_owned()));

    let read_stream = gateway
        .handle_rpc(
            ctx.clone(),
            rpc(
                "resources/read",
                Some(json!({ "uri": "chaski://streams/default/orders" })),
            ),
        )
        .await;
    let text = read_stream.result.unwrap()["contents"][0]["text"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(text.contains("ord-42"));

    // 7. Verify _sys.audit.mcp recorded both tool calls
    let audit_events = broker
        .read_events("default", MCP_AUDIT_STREAM, 1, 20)
        .await
        .unwrap();
    assert_eq!(audit_events.len(), 2);
    let first: McpAuditRecord =
        serde_json::from_slice(&audit_events[0].event.as_ref().unwrap().payload).unwrap();
    assert_eq!(first.tool_name, "chaski_publish");
    assert_eq!(first.upstream_server, "builtin");
    assert_eq!(first.agent_id, "claude-agent");
    assert_eq!(first.status, "ok");
    assert_eq!(first.args_sha256.len(), 64);
}

#[tokio::test]
async fn mcp_proxy_bridges_agents_enforces_allowlist_and_rate_limit() {
    let (_dir, broker, _schemas, agents, _tasks, gateway) = setup_gateway();

    let mock_tools = vec![
        McpTool {
            name: "query_sql".to_owned(),
            description: "Execute read-only SQL query".to_owned(),
            input_schema: json!({"type": "object", "properties": {"sql": {"type": "string"}}}),
            annotations: BTreeMap::new(),
        },
        McpTool {
            name: "drop_table".to_owned(),
            description: "Dangerous admin tool".to_owned(),
            input_schema: json!({"type": "object"}),
            annotations: BTreeMap::new(),
        },
    ];

    let transport = Arc::new(MockUpstreamTransport::new(
        mock_tools,
        Arc::new(|tool, args| {
            Ok(ToolCallResult::ok_json(json!({
                "executed": tool,
                "rows": 3,
                "sql": args.get("sql").cloned().unwrap_or(Value::Null)
            })))
        }),
    ));

    let summary = gateway
        .register_upstream_with_transport(
            UpstreamServerConfig {
                name: "postgres".to_owned(),
                endpoint: "https://mcp.internal.example/postgres".to_owned(),
                namespace: "default".to_owned(),
                auth_header: "Authorization".to_owned(),
                auth_token: Some("Bearer super-secret".to_owned()),
                allowed_agents: vec!["analyst-agent".to_owned()],
                allowed_tools: vec!["query_sql".to_owned()], // drop_table filtered out!
                rate_limit_rpm: 2,
                timeout_ms: 5_000,
                allow_private_urls: false,
            },
            transport,
        )
        .await
        .unwrap();

    assert_eq!(summary.tools.len(), 1);
    assert_eq!(summary.tools[0].name, "query_sql");
    assert!(summary.has_auth_token);

    // Bridged into AgentRegistry with capability `mcp.postgres.query_sql`.
    let routed = agents
        .route_capability(
            "default",
            "mcp.postgres.query_sql",
            None,
            chaski_agents::RoutingStrategy::LeastLoaded,
        )
        .await
        .unwrap();
    assert_eq!(routed.agent_id, "mcp-proxy:postgres");

    // Unauthorized agent does NOT see proxied tool in tools/list and gets Forbidden on call.
    let rogue_ctx = RequestContext::for_agent("rogue-agent", "default");
    let rogue_list = gateway
        .handle_rpc(rogue_ctx.clone(), rpc("tools/list", None))
        .await;
    let rogue_names: Vec<String> = rogue_list.result.unwrap()["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_owned())
        .collect();
    assert!(!rogue_names.contains(&"postgres__query_sql".to_owned()));

    let denied = gateway
        .handle_rpc(
            rogue_ctx,
            rpc(
                "tools/call",
                Some(json!({
                    "name": "postgres__query_sql",
                    "arguments": { "sql": "SELECT 1" }
                })),
            ),
        )
        .await;
    assert_eq!(denied.error.as_ref().unwrap().code, -32001);

    // Authorized agent can call twice, 3rd call hits rate limit (2 rpm).
    let ok_ctx = RequestContext::for_agent("analyst-agent", "default");
    for _ in 0..2 {
        let res = gateway
            .handle_rpc(
                ok_ctx.clone(),
                rpc(
                    "tools/call",
                    Some(json!({
                        "name": "postgres__query_sql",
                        "arguments": { "sql": "SELECT count(*) FROM invoices" }
                    })),
                ),
            )
            .await;
        assert!(res.error.is_none());
        assert_eq!(res.result.unwrap()["structuredContent"]["rows"], 3);
    }

    let limited = gateway
        .handle_rpc(
            ok_ctx,
            rpc(
                "tools/call",
                Some(json!({
                    "name": "postgres__query_sql",
                    "arguments": { "sql": "SELECT 1" }
                })),
            ),
        )
        .await;
    assert_eq!(limited.error.as_ref().unwrap().code, -32002);

    // Check stats & audit stream.
    let stats = gateway.stats().await;
    assert_eq!(stats.total_tool_calls, 4);
    assert_eq!(stats.proxied_tool_calls, 4);
    assert_eq!(stats.denied_calls, 2);
    assert_eq!(stats.upstream_servers, 1);

    let audits = broker
        .read_events("default", MCP_AUDIT_STREAM, 1, 20)
        .await
        .unwrap();
    assert_eq!(audits.len(), 4);
}
