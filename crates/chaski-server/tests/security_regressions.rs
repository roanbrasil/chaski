//! Regression tests for the unified boundary, the single admission path and durable registries.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::path::Path;
use std::time::Duration;

use chaski_log::StreamConfig;
use chaski_proto::v1::broker_service_client::BrokerServiceClient;
use chaski_proto::v1::{AckRequest, ClientControl, NackRequest, SubscribeRequest, client_control};
use chaski_server::{RunningServer, ServerConfig, spawn_server};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;

const SECRET: &str = "a-long-enough-test-secret";

struct Node {
    running: RunningServer,
    stop: oneshot::Sender<()>,
    http: reqwest::Client,
}

impl Node {
    async fn start(dir: &Path) -> Self {
        let (stop, stopped) = oneshot::channel::<()>();
        let running = spawn_server(
            ServerConfig {
                data_dir: dir.to_path_buf(),
                grpc_addr: "127.0.0.1:0".parse().unwrap(),
                http_addr: "127.0.0.1:0".parse().unwrap(),
            },
            async move {
                let _ = stopped.await;
            },
        )
        .await
        .unwrap();
        Self {
            running,
            stop,
            http: reqwest::Client::new(),
        }
    }

    async fn stop(self) {
        let _ = self.stop.send(());
        self.running
            .stopped(std::time::Duration::from_secs(30))
            .await
            .unwrap();
    }

    fn stream(&self, namespace: &str, name: &str) {
        let mut config = StreamConfig::new(namespace, name);
        config.schemaless = true;
        self.running.broker.create_stream(config).unwrap();
    }

    async fn call(
        &self,
        method: Method,
        path: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut request = self
            .http
            .request(method, format!("http://{}{path}", self.running.http_addr));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.unwrap();
        let status = response.status();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    async fn get(&self, path: &str, token: Option<&str>) -> (StatusCode, Value) {
        self.call(Method::GET, path, token, None).await
    }

    async fn post(&self, path: &str, token: Option<&str>, body: Value) -> (StatusCode, Value) {
        self.call(Method::POST, path, token, Some(body)).await
    }

    /// Issues an API key and returns its token and ID.
    async fn key(
        &self,
        by: Option<&str>,
        subject: &str,
        namespace: &str,
        role: &str,
    ) -> (String, String) {
        let kind = subject.split(':').next().unwrap();
        let (status, body) = self
            .post(
                "/admin/v1/auth/keys",
                by,
                json!({ "subject": subject, "kind": kind, "namespaces": [namespace], "roles": [role] }),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        (
            body["token"].as_str().unwrap().to_owned(),
            body["record"]["key_id"].as_str().unwrap().to_owned(),
        )
    }

    /// Issues an administrator key and turns enforcement on.
    async fn enforce(&self) -> String {
        let (admin, _) = self.key(None, "admin:root", "*", "admin").await;
        let (status, body) = self
            .post(
                "/admin/v1/auth/enforce",
                Some(&admin),
                json!({ "enforce": true }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        admin
    }
}

#[tokio::test]
async fn every_registered_route_needs_a_credential_once_enforcement_is_on() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.enforce().await;

    for path in [
        "/openapi.json",
        "/admin/v1/overview",
        "/admin/v1/auth/keys",
        "/admin/v1/cluster/status",
        "/admin/v1/webhooks",
        "/admin/v1/mcp/servers",
        "/admin/v1/a2a/remotes",
        "/a2a/v1/tasks",
        "/v1/db/stats",
        "/v1/privacy/subjects",
        "/metrics",
    ] {
        assert_eq!(
            node.get(path, None).await.0,
            StatusCode::UNAUTHORIZED,
            "{path}"
        );
    }
    assert_eq!(node.get("/healthz", None).await.0, StatusCode::OK);
    node.stop().await;
}

#[tokio::test]
async fn percent_encoded_names_do_not_escape_a_deny_rule() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.stream("prod", "secret");
    let admin = node.enforce().await;
    let (status, body) = node
        .post(
            "/admin/v1/auth/policies",
            Some(&admin),
            json!({ "rule": {
                "id": "keep-secret", "effect": "deny", "subjects": ["*"],
                "actions": ["delete_stream"], "namespaces": ["prod"],
                "streams": ["secret"], "event_types": ["*"]
            }}),
        )
        .await;
    assert!(status.is_success(), "{status} {body}");

    for path in [
        "/admin/v1/streams/prod/secret",
        "/admin/v1/streams/%70rod/%73ecret",
    ] {
        let (status, _) = node.call(Method::DELETE, path, Some(&admin), None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
    }
    assert!(
        node.running
            .broker
            .get_stream("prod", "secret")
            .await
            .is_ok()
    );
    node.stop().await;
}

#[tokio::test]
async fn a_task_of_another_tenant_looks_like_a_missing_task() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    let admin = node.enforce().await;
    let (owner, _) = node.key(Some(&admin), "agent:owner", "red", "admin").await;
    let (other, _) = node.key(Some(&admin), "agent:other", "blue", "admin").await;

    let (status, task) = node
        .post(
            "/a2a/v1/message:send",
            Some(&owner),
            json!({ "namespace": "red", "message": { "role": "user", "parts": [{ "text": "hi" }] } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{task}");
    let id = task["task"]["id"].as_str().unwrap();
    assert_eq!(
        node.get(&format!("/a2a/v1/tasks/{id}"), Some(&owner))
            .await
            .0,
        StatusCode::OK
    );

    let missing = uuid::Uuid::new_v4().to_string();
    let hide = |body: Value, id: &str| body.to_string().replace(id, "ID");
    let (status_a, a) = node.get(&format!("/a2a/v1/tasks/{id}"), Some(&other)).await;
    let (status_b, b) = node
        .get(&format!("/a2a/v1/tasks/{missing}"), Some(&other))
        .await;
    assert_eq!(status_a, StatusCode::NOT_FOUND);
    assert_eq!((status_a, hide(a, id)), (status_b, hide(b, &missing)));

    for method in [
        "tasks/get",
        "tasks/cancel",
        "tasks/pushNotificationConfig/get",
    ] {
        let rpc = |id: &str| json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": { "id": id } });
        let (_, a) = node.post("/a2a", Some(&other), rpc(id)).await;
        let (_, b) = node.post("/a2a", Some(&other), rpc(&missing)).await;
        assert!(a["error"].is_object(), "{method}: {a}");
        assert_eq!(hide(a, id), hide(b, &missing), "{method}");
    }
    node.stop().await;
}

#[tokio::test]
async fn a_revoked_key_cannot_keep_acknowledging_on_an_open_stream() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.stream("default", "orders");
    let admin = node.enforce().await;
    let (token, key_id) = node
        .key(Some(&admin), "agent:reader", "default", "agent")
        .await;

    let mut grpc = BrokerServiceClient::connect(format!("http://{}", node.running.grpc_addr))
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(4);
    tx.send(ClientControl {
        control: Some(client_control::Control::Subscribe(SubscribeRequest {
            namespace: "default".into(),
            stream: "orders".into(),
            consumer_group: "workers".into(),
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let mut request = tonic::Request::new(ReceiverStream::new(rx));
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let mut deliveries = grpc.subscribe_bidi(request).await.unwrap().into_inner();

    let (status, _) = node
        .call(
            Method::DELETE,
            &format!("/admin/v1/auth/keys/{key_id}"),
            Some(&admin),
            None,
        )
        .await;
    assert!(status.is_success());
    tx.send(ClientControl {
        control: Some(client_control::Control::Ack(AckRequest {
            namespace: "default".into(),
            stream: "orders".into(),
            consumer_group: "workers".into(),
            delivery_id: "any".into(),
        })),
    })
    .await
    .unwrap();
    let refusal = tokio::time::timeout(Duration::from_secs(5), deliveries.message())
        .await
        .expect("the server must answer the acknowledgement")
        .unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::PermissionDenied);
    node.stop().await;
}

#[tokio::test]
async fn a_subscriber_that_asks_learns_that_its_answer_had_no_effect() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    let mut grpc = BrokerServiceClient::connect(format!("http://{}", node.running.grpc_addr))
        .await
        .unwrap();
    let event = |id: &str| json!({ "id": id, "type": "t", "payload": {} });

    for (stream, report) in [("asks", true), ("older-client", false)] {
        node.stream("default", stream);
        let path = format!("/v1/namespaces/default/streams/{stream}/events");
        let (tx, rx) = mpsc::channel(8);
        let send = async |control| {
            let control = Some(control);
            tx.send(ClientControl { control }).await.unwrap();
        };
        let ack = |delivery_id: &str| {
            client_control::Control::Ack(AckRequest {
                namespace: "default".into(),
                stream: stream.into(),
                consumer_group: "workers".into(),
                delivery_id: delivery_id.into(),
            })
        };
        let nack = client_control::Control::Nack(NackRequest {
            namespace: "default".into(),
            stream: stream.into(),
            consumer_group: "workers".into(),
            delivery_id: "unknown".into(),
            ..Default::default()
        });
        send(client_control::Control::Subscribe(SubscribeRequest {
            namespace: "default".into(),
            stream: stream.into(),
            consumer_group: "workers".into(),
            report_failed_answers: report,
            ..Default::default()
        }))
        .await;
        let request = ReceiverStream::new(rx);
        let mut deliveries = grpc.subscribe_bidi(request).await.unwrap().into_inner();
        let mut next = async || {
            tokio::time::timeout(Duration::from_secs(20), deliveries.message())
                .await
                .expect("nothing arrives")
                .unwrap()
                .unwrap()
        };
        let (status, _) = node.post(&path, None, event("first")).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let first = next().await;
        assert!(first.failed_answer.is_none());

        // The second acknowledgement of a delivery comes too late, like one for an old attempt.
        send(ack(&first.delivery_id)).await;
        send(ack(&first.delivery_id)).await;
        send(nack).await;
        if report {
            for id in [first.delivery_id.as_str(), "unknown"] {
                let answer = next().await;
                assert_eq!(answer.delivery_id, id);
                assert!(answer.event.is_none());
                assert!(answer.failed_answer.unwrap().not_pending);
            }
        }
        // An older client gets only events.
        node.post(&path, None, event("second")).await;
        let second = next().await;
        assert_eq!(second.event.unwrap().id, "second");
    }
    node.stop().await;
}

#[tokio::test]
async fn an_agent_key_stays_inside_its_namespace_on_mcp() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.stream("red", "orders");
    node.stream("blue", "orders");
    let admin = node.enforce().await;
    let (red, _) = node.key(Some(&admin), "agent:red", "red", "agent").await;
    let publish = |namespace: &str| {
        json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
            "name": "chaski_publish",
            "arguments": { "namespace": namespace, "stream": "orders",
                           "event_type": "order.created", "payload": { "ok": true } }
        }})
    };

    assert_eq!(
        node.post("/mcp", None, publish("red")).await.0,
        StatusCode::UNAUTHORIZED
    );
    let (_, body) = node.post("/mcp", Some(&red), publish("red")).await;
    assert!(body["error"].is_null(), "{body}");
    node.post("/mcp", Some(&red), publish("blue")).await;

    let stored = |ns: &'static str| node.running.broker.read_events(ns, "orders", 1, 10);
    assert_eq!(stored("red").await.unwrap().len(), 1);
    assert_eq!(stored("blue").await.unwrap().len(), 0);
    node.stop().await;
}

#[tokio::test]
async fn mcp_side_effects_and_listings_follow_the_callers_permissions() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    for (ns, name) in [("red", "orders"), ("red", "secret"), ("blue", "orders")] {
        node.stream(ns, name);
    }
    let admin = node.enforce().await;
    let (red, _) = node.key(Some(&admin), "agent:red", "red", "agent").await;
    let mcp = async |token: &str, headers: &[(&str, &str)], method: &str, params: Value| {
        let mut request = node
            .http
            .post(format!("http://{}/mcp", node.running.http_addr))
            .bearer_auth(token)
            .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = request.send().await.unwrap();
        (response.status(), response.json::<Value>().await.unwrap())
    };
    let call = |name: &str, arguments: Value| json!({ "name": name, "arguments": arguments });

    // A schedule outlives the credential of its author.
    let schedule = |id: &str| {
        call(
            "chaski_schedule_create",
            json!({ "id": id, "namespace": "red", "stream": "secret", "event_type": "tick",
                    "interval_ms": 3_600_000, "payload": { "n": 1 } }),
        )
    };
    let (_, body) = mcp(&red, &[], "tools/call", schedule("agent")).await;
    assert!(!body["error"].is_null(), "{body}");
    let (_, body) = mcp(&admin, &[], "tools/call", schedule("admin")).await;
    assert!(body["error"].is_null(), "{body}");

    // Listings leave out what a deny rule hides.
    let (status, body) = node
        .post(
            "/admin/v1/auth/policies",
            Some(&admin),
            json!({ "rule": {
                "id": "hide-secret", "effect": "deny", "subjects": ["agent:*"],
                "actions": ["subscribe"], "namespaces": ["red"],
                "streams": ["secret"], "event_types": ["*"]
            }}),
        )
        .await;
    assert!(status.is_success(), "{body}");
    for (method, params) in [
        ("tools/call", call("chaski_list_streams", json!({}))),
        ("tools/call", call("chaski_schedule_list", json!({}))),
        ("resources/read", json!({ "uri": "chaski://streams" })),
    ] {
        let (_, body) = mcp(&red, &[], method, params.clone()).await;
        assert!(body["error"].is_null(), "{body}");
        assert!(!body.to_string().contains("secret"), "{body}");
        let (_, body) = mcp(&admin, &[], method, params).await;
        assert!(body.to_string().contains("secret"), "{body}");
    }

    // Comparing streams must not let an agent write to a system stream.
    let publish = call(
        "chaski_publish",
        json!({ "namespace": "red", "stream": "orders", "event_type": "t",
                "partition_key": "k", "payload": { "ok": true } }),
    );
    let (_, body) = mcp(&red, &[], "tools/call", publish).await;
    assert!(body["error"].is_null(), "{body}");
    let compare = call(
        "chaski_eval_compare",
        json!({ "namespace": "red", "baseline_stream": "orders", "candidate_stream": "orders" }),
    );
    let archived = async || {
        node.running
            .broker
            .get_stream("red", "_sys.evals")
            .await
            .is_ok()
    };
    let (_, body) = mcp(&red, &[], "tools/call", compare.clone()).await;
    assert!(body["error"].is_null(), "{body}");
    assert!(!archived().await);
    let (_, body) = mcp(&admin, &[], "tools/call", compare).await;
    assert!(body["error"].is_null(), "{body}");
    assert!(archived().await);

    // Escalating to a person writes to the task registry before the tool runs.
    let tasks = &node.running.task_manager;
    let foreign = tasks
        .submit_task("blue", "work", None, None, json!({}), i64::MAX)
        .await
        .unwrap();
    let (status, body) = node
        .post(
            "/admin/v1/auth/sandbox/policies",
            Some(&admin),
            json!({ "id": "ask", "agent_pattern": "*", "hitl_risk_tools": ["chaski_publish"] }),
        )
        .await;
    assert!(status.is_success(), "{body}");
    let before = tasks.list_tasks("blue").await;
    let risky = || call("chaski_publish", json!({ "stream": "orders" }));
    let (status, body) = mcp(
        &red,
        &[("x-chaski-namespace", "blue")],
        "tools/call",
        risky(),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = mcp(
        &red,
        &[("x-chaski-task-id", &foreign.task_id)],
        "tools/call",
        risky(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_ne!(body["result"]["task_id"], json!(foreign.task_id));
    let after = tasks.list_tasks("blue").await;
    assert_eq!(json!(before), json!(after));
    node.stop().await;
}

#[tokio::test]
async fn a_metrics_key_reads_metrics_and_nothing_else() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.stream("default", "orders");
    let admin = node.enforce().await;
    let (key, _) = node
        .key(Some(&admin), "service:prometheus", "default", "metrics")
        .await;
    assert_eq!(node.get("/metrics", Some(&key)).await.0, StatusCode::OK);
    for path in [
        "/admin/v1/streams",
        "/admin/v1/auth/keys",
        "/v1/namespaces/default/streams/orders/events",
    ] {
        let (status, _) = node.get(path, Some(&key)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
    }

    // The API description states which operations need a credential.
    let (_, spec) = node.get("/openapi.json", Some(&admin)).await;
    assert_eq!(spec["security"], json!([{ "bearer": [] }]));
    assert_eq!(spec["paths"]["/healthz"]["get"]["security"], json!([]));
    let keys = &spec["paths"]["/admin/v1/auth/keys"]["get"];
    assert!(keys["security"].is_null() && !keys["responses"]["401"].is_null());
    node.stop().await;
}

#[tokio::test]
async fn an_ai_key_cannot_escape_its_limits() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    let ask = async |authorization: String, model: &str, max_tokens: u32| {
        let response = node
            .http
            .post(format!(
                "http://{}/ai/v1/chat/completions",
                node.running.http_addr
            ))
            .header("authorization", authorization)
            .json(&json!({ "model": model, "max_tokens": max_tokens,
                           "messages": [{ "role": "user", "content": "hello" }] }))
            .send()
            .await
            .unwrap();
        response.status()
    };
    let (status, body) = node
        .post(
            "/admin/v1/ai/keys",
            None,
            json!({ "agent_id": "a", "max_cost_usd_micros": 5000,
                    "allowed_models": ["chaski-echo"] }),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let key = body["key"].as_str().unwrap_or_else(|| panic!("{body}"));
    for spaces in [" ", "  ", "   "] {
        let header = || format!("Bearer{spaces}{key}");
        assert!(ask(header(), "chaski-echo", 10).await.is_success());
        assert!(!ask(header(), "chaski-echo-alt", 10).await.is_success());
        // More tokens than the budget pays for: refused before the provider is called.
        assert!(!ask(header(), "chaski-echo", 100_000).await.is_success());
    }
    node.stop().await;
}

#[tokio::test]
async fn a_signed_webhook_needs_no_credential_but_obeys_policy_and_replay_protection() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.stream("default", "orders");
    let admin = node.enforce().await;
    node.post(
        "/admin/v1/auth/policies",
        Some(&admin),
        json!({ "rule": {
            "id": "no-refunds", "effect": "deny", "subjects": ["*"],
            "actions": ["publish"], "namespaces": ["default"],
            "streams": ["orders"], "event_types": ["order.refunded"]
        }}),
    )
    .await;
    for event_type in ["order.refunded", "order.paid"] {
        let (status, body) = node
            .post(
                "/admin/v1/ingest/webhooks",
                Some(&admin),
                json!({ "source": event_type, "namespace": " ", "stream": "orders",
                        "event_type": event_type, "signing_secret": SECRET }),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
    }
    // The sender has no broker credential: the signature is what admits the event.
    let send = |source: &'static str, signature: String| {
        node.http
            .post(format!(
                "http://{}/v1/ingest/webhooks/{source}",
                node.running.http_addr
            ))
            .header("x-chaski-signature-256", signature)
            .body("{}")
            .send()
    };
    let signature = || chaski_gateway_mcp::sign_webhook_payload(SECRET, 1_765_000_000, b"{}");
    let refused = send("order.refunded", signature()).await.unwrap();
    assert_eq!(refused.status(), StatusCode::FORBIDDEN);
    let unsigned = send("order.paid", "t=1,v1=00".into()).await.unwrap();
    assert_eq!(unsigned.status(), StatusCode::UNAUTHORIZED);
    for _ in 0..2 {
        let accepted = send("order.paid", signature()).await.unwrap();
        assert_eq!(accepted.status(), StatusCode::ACCEPTED);
    }
    let stored = node
        .running
        .broker
        .read_events("default", "orders", 1, 10)
        .await
        .unwrap();
    assert_eq!(stored.len(), 1, "a replay must not be stored twice");
    node.stop().await;
}

#[tokio::test]
async fn control_plane_registrations_survive_a_restart() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    for stream in ["source", "target"] {
        node.stream("default", stream);
    }
    let created = [
        (
            "/admin/v1/webhooks",
            json!({ "id": "hook-1", "source_stream": "source", "target_url": "https://example.com/hook" }),
        ),
        (
            "/admin/v1/schedules",
            json!({ "id": "schedule-1", "namespace": "default", "stream": "source",
                    "event_type": "tick", "payload": {}, "cron": "@every 1h" }),
        ),
        (
            "/admin/v1/pipes",
            json!({ "id": "pipe-1", "namespace": "default", "source_stream": "source",
                    "target_stream": "target", "event_type_filter": "a.*" }),
        ),
        (
            "/admin/v1/ingest/webhooks",
            json!({ "source": "source-1", "namespace": "default", "stream": "source",
                    "event_type": "in", "signing_secret": SECRET }),
        ),
        (
            "/admin/v1/mcp/triggers",
            json!({ "id": "trigger-1", "namespace": "default", "stream": "source",
                    "url": "https://example.com/hook", "signing_secret": SECRET }),
        ),
        (
            "/admin/v1/ai/keys",
            json!({ "agent_id": "agent-1", "max_cost_usd_micros": 1000 }),
        ),
    ];
    for (path, body) in &created {
        let (status, answer) = node.post(path, None, body.clone()).await;
        assert!(status.is_success(), "{path}: {status} {answer}");
    }
    node.stop().await;

    let node = Node::start(dir.path()).await;
    for ((path, _), id) in created.iter().zip([
        "hook-1",
        "schedule-1",
        "pipe-1",
        "source-1",
        "trigger-1",
        "agent-1",
    ]) {
        let (status, listed) = node.get(path, None).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert!(
            listed.to_string().contains(id),
            "{path} lost {id}: {listed}"
        );
        assert!(
            !listed.to_string().contains(SECRET),
            "{path} shows its secret"
        );
    }
    node.stop().await;
}

#[tokio::test]
async fn deleted_registrations_stay_deleted_after_a_restart() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.stream("default", "source");
    node.post(
        "/admin/v1/webhooks",
        None,
        json!({ "id": "hook-1", "source_stream": "source", "target_url": "https://example.com/hook" }),
    )
    .await;
    let (status, _) = node
        .call(Method::DELETE, "/admin/v1/webhooks/hook-1", None, None)
        .await;
    assert!(status.is_success());
    node.stop().await;

    let node = Node::start(dir.path()).await;
    let (_, listed) = node.get("/admin/v1/webhooks", None).await;
    assert!(!listed.to_string().contains("hook-1"), "{listed}");
    node.stop().await;
}

#[tokio::test]
async fn the_audit_chain_verifies_past_one_page_and_across_restarts() {
    let before = chaski_auth::audit::audit_timing();
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    for _ in 0..260 {
        node.key(None, "agent:audit", "default", "agent").await;
    }
    node.stop().await;

    let node = Node::start(dir.path()).await;
    for _ in 0..260 {
        node.key(None, "agent:audit", "default", "agent").await;
    }
    let (status, report) = node.get("/admin/v1/auth/audit/verify", None).await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["valid"], true, "{report}");
    let checked = report["entries_checked"].as_u64().unwrap();
    let after = chaski_auth::audit::audit_timing();
    assert!(after.locks - before.locks >= 520);
    assert!(after.append_us > before.append_us);
    assert!(
        checked >= 520,
        "only {checked} entries were checked: {report}"
    );
    node.stop().await;
}

#[tokio::test]
async fn an_action_of_unknown_outcome_is_checked_before_it_runs_again() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    let admin = node.enforce().await;
    let (red, _) = node.key(Some(&admin), "agent:red", "red", "agent").await;
    let (blue, _) = node.key(Some(&admin), "agent:blue", "blue", "agent").await;
    for rule in [
        json!({ "id": "no-wires", "effect": "deny", "subjects": ["agent:*"],
                "actions": ["publish"], "namespaces": ["*"],
                "streams": ["_actions"], "event_types": ["bank.*"] }),
        json!({ "id": "humans-settle", "effect": "deny", "subjects": ["agent:*"],
                "actions": ["publish"], "namespaces": ["*"],
                "streams": ["_actions"], "event_types": ["action.resolved"] }),
    ] {
        let rule = json!({ "rule": rule });
        let policies = "/admin/v1/auth/policies";
        let (status, body) = node.post(policies, Some(&admin), rule).await;
        assert!(status.is_success(), "{body}");
    }
    let actions = "/admin/v1/actions/red";
    let refund = |tool: &str| {
        json!({ "action_id": "refund-1", "tool": tool,
                "arguments": { "order": 1 }, "lease_seconds": 1 })
    };
    let pay = refund("payments.refund");
    assert_eq!(node.post(actions, None, pay.clone()).await.0, 401);
    assert_eq!(node.post(actions, Some(&blue), pay.clone()).await.0, 403);
    assert_eq!(
        node.post(actions, Some(&red), refund("bank.wire")).await.0,
        403
    );
    let (status, body) = node.post(actions, Some(&red), pay.clone()).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["decision"], "execute");
    assert_eq!(body["action"]["executor"], "agent:red");
    let token = body["token"].clone();

    // The agent disappears, and so does the broker.
    node.stop().await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let node = Node::start(dir.path()).await;
    let tool = async |name: &str, arguments: Value| {
        let call = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                           "params": { "name": name, "arguments": arguments } });
        node.post("/mcp", Some(&red), call).await.1
    };
    let mut again = pay.clone();
    again["namespace"] = json!("red");
    let again = tool("chaski_action_begin", again).await.to_string();
    assert!(
        again.contains("check") && !again.contains("token"),
        "{again}"
    );
    let open = format!("{actions}?status=uncertain");
    let (status, body) = node.call(Method::GET, &open, Some(&red), None).await;
    assert_eq!(status, 200);
    assert_eq!(body[0]["action_id"], "refund-1");
    assert!(body[0]["token"].is_null());
    let (status, _) = node.call(Method::GET, &open, Some(&blue), None).await;
    assert_eq!(status, 403);

    // This policy leaves the decision to people.
    let resolve = format!("{actions}/refund-1/resolve");
    let found = json!({ "happened": false, "result": "no refund at the bank" });
    assert_eq!(node.post(&resolve, Some(&red), found.clone()).await.0, 403);
    let refused = json!({ "namespace": "red", "action_id": "refund-1", "happened": false });
    let refused = tool("chaski_action_resolve", refused).await;
    assert!(!refused["error"].is_null(), "{refused}");
    assert_eq!(node.post(&resolve, Some(&admin), found).await.0, 200);

    let (_, body) = node.post(actions, Some(&red), pay.clone()).await;
    assert_eq!(body["decision"], "execute");
    assert_eq!(body["action"]["attempt"], 2);
    let finish = format!("{actions}/refund-1/finish");
    let done = |token: &Value| json!({ "token": token, "happened": true, "result": { "id": 9 } });
    assert_eq!(node.post(&finish, Some(&red), done(&token)).await.0, 409);
    let (status, body) = node.post(&finish, Some(&red), done(&body["token"])).await;
    assert_eq!(status, 200, "{body}");
    let (_, body) = node.post(actions, Some(&red), pay).await;
    assert_eq!(body["decision"], "use_result");
    assert_eq!(body["action"]["result"]["id"], 9);
    node.stop().await;
}

#[tokio::test]
async fn guarded_publish_obeys_the_rules_of_every_other_publish() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.stream("red", "orders");
    node.stream("blue", "orders");
    let admin = node.enforce().await;
    let (red, _) = node.key(Some(&admin), "agent:red", "red", "agent").await;
    let send = async |namespace: &str, stream: &str, kind: &str, id: &str| {
        let event = json!({ "namespace": namespace, "stream": stream, "event_type": kind,
                            "event_id": id, "agent_id": "human:boss", "entity_id": "order-1",
                            "canonical_effect": "paid", "payload": { "ok": true } });
        node.post("/v1/events/guarded-publish", Some(&red), event)
            .await
    };
    assert_eq!(send("blue", "orders", "paid", "1").await.0, 403);
    assert_eq!(send("red", "_sys.audit.security", "paid", "1").await.0, 403);
    assert_eq!(send("red", "orders", "approval.decided", "1").await.0, 403);

    // A failed publish leaves nothing behind that would swallow the retry.
    assert_eq!(send("red", "missing", "paid", "1").await.0, 404);
    let (status, body) = send("red", "orders", "paid", "1").await;
    assert_eq!(status, 201, "{body}");
    let stored = node.running.broker.read_events("red", "orders", 1, 10);
    let stored = stored.await.unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].event.as_ref().unwrap().sender, "agent:red");
    let (status, body) = send("red", "orders", "paid", "1").await;
    assert_eq!((status.as_u16(), &body["published"]), (200, &json!(false)));
    node.stop().await;
}

#[tokio::test]
async fn forks_need_permissions_on_both_streams() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.stream("red", "orders");
    let admin = node.enforce().await;
    let (red, _) = node.key(Some(&admin), "agent:red", "red", "agent").await;
    let (blue, _) = node.key(Some(&admin), "agent:blue", "blue", "agent").await;
    let send = async |token: &str, stream: &str, id: &str, kind: &str| {
        let path = format!("/v1/namespaces/red/streams/{stream}/events");
        let event = json!({ "id": id, "type": kind, "payload": { "id": id } });
        node.post(&path, Some(token), event).await.0
    };
    assert_eq!(send(&red, "orders", "1", "placed").await, 202);
    let forks = "/admin/v1/streams/red/orders/forks";
    let fork = |name: &str| json!({ "name": name, "ttl_seconds": 60 });

    // Agents cannot create streams by default, so they cannot fork either.
    assert_eq!(node.post(forks, None, fork("try-1")).await.0, 401);
    assert_eq!(node.post(forks, Some(&red), fork("try-1")).await.0, 403);
    for rule in [
        json!({ "id": "fork", "effect": "allow", "subjects": ["agent:*"],
                "actions": ["create_stream"], "namespaces": ["*"],
                "streams": ["try-*"], "event_types": ["*"] }),
        json!({ "id": "no-cancel", "effect": "deny", "subjects": ["agent:*"],
                "actions": ["publish"], "namespaces": ["*"],
                "streams": ["orders"], "event_types": ["cancelled"] }),
    ] {
        let rule = json!({ "rule": rule });
        let policies = "/admin/v1/auth/policies";
        let (status, body) = node.post(policies, Some(&admin), rule).await;
        assert!(status.is_success(), "{body}");
    }
    assert_eq!(node.post(forks, Some(&blue), fork("try-1")).await.0, 403);
    assert_eq!(node.post(forks, Some(&red), fork("other")).await.0, 403);
    let (status, body) = node.post(forks, Some(&red), fork("try-1")).await;
    assert_eq!(status, 201, "{body}");
    assert_eq!(body["fork"]["source"]["name"], "orders");
    assert_eq!(body["total_messages"], 1);
    assert_eq!(node.post(forks, Some(&red), fork("try-1")).await.0, 409);

    // A fork must not smuggle in an event that its author may not publish to the source.
    let promote = async |token: &str, fork: &str| {
        let path = format!("/admin/v1/streams/red/{fork}/promote");
        node.post(&path, Some(token), json!({})).await
    };
    assert_eq!(send(&red, "try-1", "2", "cancelled").await, 202);
    assert_eq!(promote(&red, "try-1").await.0, 403);
    assert_eq!(promote(&blue, "try-1").await.0, 403);
    let stored = || node.running.broker.read_events("red", "orders", 1, 10);
    assert_eq!(stored().await.unwrap().len(), 1);

    // The same steps through MCP.
    let tool = async |name: &str, arguments: Value| {
        let call = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                           "params": { "name": name, "arguments": arguments } });
        node.post("/mcp", Some(&red), call).await.1
    };
    let refused = tool(
        "chaski_promote_fork",
        json!({ "namespace": "red", "fork": "try-1" }),
    )
    .await;
    assert!(!refused["error"].is_null(), "{refused}");
    let made = json!({ "namespace": "red", "stream": "orders", "name": "other" });
    let refused = tool("chaski_fork_stream", made).await;
    assert!(!refused["error"].is_null(), "{refused}");
    let made = json!({ "namespace": "red", "stream": "orders", "name": "try-2" });
    let made = tool("chaski_fork_stream", made).await;
    assert!(made["error"].is_null(), "{made}");
    assert_eq!(send(&red, "try-2", "3", "shipped").await, 202);
    let done = tool(
        "chaski_promote_fork",
        json!({ "namespace": "red", "fork": "try-2" }),
    )
    .await;
    assert!(done["error"].is_null(), "{done}");
    assert_eq!(stored().await.unwrap().len(), 2);

    // The source moved on, so the first fork is stale even for an administrator.
    assert_eq!(promote(&admin, "try-1").await.0, 409);
    assert_eq!(stored().await.unwrap().len(), 2);
    node.stop().await;
}
