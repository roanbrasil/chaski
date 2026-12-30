//! Keys, rules and grants changed through the leader hold on every member and after a failover.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use chaski_log::RaftRole;
use chaski_server::{ClusterConfig, RunningServer, ServerConfig, spawn_quorum_server};
use serde_json::{Value, json};
use tempfile::tempdir;

async fn leader(servers: &[Option<RunningServer>]) -> usize {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        for (i, server) in servers.iter().enumerate() {
            let Some(server) = server else { continue };
            if server.raft_node.status().await.role == RaftRole::Leader {
                return i;
            }
        }
        assert!(Instant::now() < deadline, "no leader elected on its own");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Sends an administrative change to the leader, following it while the cluster settles.
async fn change(
    http: &reqwest::Client,
    servers: &[Option<RunningServer>],
    token: Option<&str>,
    method: reqwest::Method,
    path: &str,
    body: &Value,
) -> (u16, Value) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let at = servers[leader(servers).await].as_ref().unwrap().http_addr;
        let mut request = http
            .request(method.clone(), format!("http://{at}{path}"))
            .json(body);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        let body = response.json().await.unwrap_or(Value::Null);
        if status != 503 || Instant::now() >= deadline {
            return (status, body);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Waits until every running member answers `path` with `expected` for `token`.
async fn everywhere(
    http: &reqwest::Client,
    servers: &[Option<RunningServer>],
    token: Option<&str>,
    path: &str,
    expected: u16,
) {
    let deadline = Instant::now() + Duration::from_secs(15);
    for server in servers.iter().flatten() {
        loop {
            let mut request = http.get(format!("http://{}{path}", server.http_addr));
            if let Some(token) = token {
                request = request.bearer_auth(token);
            }
            let status = request.send().await.unwrap().status().as_u16();
            if status == expected {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{path} answers {status} instead of {expected}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

type Servers = Vec<Option<RunningServer>>;
type Shutdown = Vec<Option<tokio::sync::oneshot::Sender<()>>>;

/// Starts three members that know each other.
async fn cluster(dirs: &[tempfile::TempDir; 3]) -> (Servers, Shutdown) {
    let mut shutdown = Vec::new();
    let mut servers = Vec::new();
    for (i, dir) in dirs.iter().enumerate() {
        let id = u64::try_from(i).unwrap() + 1;
        let peers: BTreeMap<u64, String> = (1..=3)
            .filter(|p| *p != id)
            .map(|p| (p, String::new()))
            .collect();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        shutdown.push(Some(tx));
        servers.push(Some(
            spawn_quorum_server(
                ServerConfig {
                    data_dir: dir.path().to_path_buf(),
                    grpc_addr: "127.0.0.1:0".parse().unwrap(),
                    http_addr: "127.0.0.1:0".parse().unwrap(),
                },
                ClusterConfig {
                    node_id: id,
                    peers,
                    auto_elect_standalone: false,
                    auto_elect: true,
                    shared_secret: Some("permission-replication-secret-2026".to_owned()),
                },
                async move {
                    let _ = rx.await;
                },
            )
            .await
            .unwrap(),
        ));
    }
    let urls: Vec<String> = servers
        .iter()
        .flatten()
        .map(|s| format!("http://{}", s.http_addr))
        .collect();
    for (i, server) in servers.iter().flatten().enumerate() {
        let transport = server.raft_transport.as_ref().unwrap();
        for (j, url) in urls.iter().enumerate() {
            if i != j {
                transport.set_peer(u64::try_from(j).unwrap() + 1, url).await;
            }
        }
    }
    (servers, shutdown)
}

/// Stops the leader and waits for the next one.
async fn lose_leader(servers: &mut Servers, shutdown: &mut Shutdown) {
    let lost = leader(servers).await;
    let _ = shutdown[lost].take().unwrap().send(());
    let _ = servers[lost].take().unwrap().handle.await;
    leader(servers).await;
}

/// Waits until every running member answers `path` with a body that `accept` accepts.
async fn agree(
    http: &reqwest::Client,
    servers: &[Option<RunningServer>],
    path: &str,
    accept: impl Fn(&Value) -> bool,
) {
    let deadline = Instant::now() + Duration::from_secs(15);
    for server in servers.iter().flatten() {
        loop {
            let url = format!("http://{}{path}", server.http_addr);
            let body: Value = http.get(url).send().await.unwrap().json().await.unwrap();
            if accept(&body) {
                break;
            }
            assert!(Instant::now() < deadline, "{path} still answers {body}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permissions_hold_on_every_member_and_after_a_change_of_leader() {
    use reqwest::Method;

    let dirs = [tempdir().unwrap(), tempdir().unwrap(), tempdir().unwrap()];
    let (mut servers, mut shutdown) = cluster(&dirs).await;
    let http = reqwest::Client::new();
    let keys = "/admin/v1/auth/keys";
    let key = |subject: &str, kind: &str, namespace: &str, role: &str| json!({ "subject": subject, "kind": kind, "namespaces": [namespace], "roles": [role] });

    // Issue keys, then turn enforcement on. Every member follows.
    let (status, admin) = change(
        &http,
        &servers,
        None,
        Method::POST,
        keys,
        &key("human:root", "human", "*", "admin"),
    )
    .await;
    assert_eq!(status, 201, "{admin}");
    let admin = admin["token"].as_str().unwrap().to_owned();
    let (status, agent) = change(
        &http,
        &servers,
        None,
        Method::POST,
        keys,
        &key("agent:red", "agent", "red", "agent"),
    )
    .await;
    assert_eq!(status, 201, "{agent}");
    let agent_id = agent["key_id"]
        .as_str()
        .or_else(|| agent["record"]["key_id"].as_str())
        .unwrap()
        .to_owned();
    let agent = agent["token"].as_str().unwrap().to_owned();
    let (status, body) = change(
        &http,
        &servers,
        Some(&admin),
        Method::POST,
        "/admin/v1/auth/enforce",
        &json!({ "enforce": true }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    everywhere(&http, &servers, None, keys, 401).await;
    everywhere(&http, &servers, Some(&admin), keys, 200).await;
    everywhere(&http, &servers, Some(&agent), keys, 403).await;

    // A member that is not the leader refuses the change instead of keeping it to itself.
    let follower = (leader(&servers).await + 1) % 3;
    let response = http
        .post(format!(
            "http://{}{keys}",
            servers[follower].as_ref().unwrap().http_addr
        ))
        .bearer_auth(&admin)
        .json(&key("agent:lost", "agent", "red", "agent"))
        .send()
        .await
        .unwrap();
    assert!([201, 503].contains(&response.status().as_u16()));

    // Two simultaneous changes both hold.
    let one = key("agent:one", "agent", "red", "agent");
    let two = key("agent:two", "agent", "red", "agent");
    let (one, two) = tokio::join!(
        change(&http, &servers, Some(&admin), Method::POST, keys, &one),
        change(&http, &servers, Some(&admin), Method::POST, keys, &two),
    );
    assert_eq!((one.0, two.0), (201, 201));
    for token in [&one.1["token"], &two.1["token"]] {
        everywhere(&http, &servers, token.as_str(), keys, 403).await;
    }

    // An action that was handed out before the failover is not handed out again after it.
    let actions = "/admin/v1/actions/red";
    let refund =
        json!({ "action_id": "refund-1", "tool": "payments.refund", "lease_seconds": 600 });
    let token = one.1["token"].as_str();
    let begun = change(&http, &servers, token, Method::POST, actions, &refund).await;
    assert_eq!(begun.1["decision"], "execute", "{}", begun.1);
    let guarded = json!({ "action_id": "refund-2", "tool": "payments.refund", "approvals": 1 });
    let asked = change(&http, &servers, token, Method::POST, actions, &guarded).await;
    assert_eq!(asked.1["decision"], "await_votes", "{}", asked.1);

    // A revocation survives the loss of the leader that accepted it.
    let (status, _) = change(
        &http,
        &servers,
        Some(&admin),
        Method::DELETE,
        &format!("{keys}/{agent_id}"),
        &Value::Null,
    )
    .await;
    assert!((200..300).contains(&status));
    let lost = leader(&servers).await;
    let _ = shutdown[lost].take().unwrap().send(());
    let _ = servers[lost].take().unwrap().handle.await;
    leader(&servers).await;
    everywhere(&http, &servers, Some(&agent), keys, 401).await;
    everywhere(&http, &servers, one.1["token"].as_str(), keys, 403).await;
    everywhere(&http, &servers, None, keys, 401).await;
    let voter = two.1["token"].as_str();
    let again = change(&http, &servers, voter, Method::POST, actions, &refund).await;
    assert_eq!(again.1["decision"], "wait", "{}", again.1);
    let vote = format!("{actions}/refund-2/vote");
    let approve = json!({ "approve": true });
    let own = change(&http, &servers, token, Method::POST, &vote, &approve).await;
    assert_eq!(own.0, 409);
    let approved = change(&http, &servers, voter, Method::POST, &vote, &approve).await;
    assert_eq!(approved.1["status"], "approved", "{}", approved.1);
    let run = change(&http, &servers, token, Method::POST, actions, &guarded).await;
    assert_eq!(run.1["decision"], "execute", "{}", run.1);
    let (status, body) = change(
        &http,
        &servers,
        Some(&admin),
        Method::POST,
        keys,
        &key("agent:late", "agent", "red", "agent"),
    )
    .await;
    assert_eq!(status, 201, "{body}");

    // The new leader continued the audit chain of the old one.
    let at = servers[leader(&servers).await].as_ref().unwrap();
    let report = at.security.verify_audit_chain().await.unwrap();
    assert!(report.valid && report.entries_checked > 0, "{report:?}");

    for tx in shutdown.into_iter().flatten() {
        let _ = tx.send(());
    }
    for server in servers.into_iter().flatten() {
        let _ = server.handle.await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registrations_and_budgets_survive_the_loss_of_the_leader() {
    use reqwest::Method;

    let dirs = [tempdir().unwrap(), tempdir().unwrap(), tempdir().unwrap()];
    let (mut servers, mut shutdown) = cluster(&dirs).await;
    let http = reqwest::Client::new();

    let hour = 3_600_000;
    for (path, body) in [
        (
            "/admin/v1/schedules",
            json!({ "id": "tick", "stream": "ticks", "event_type": "tick", "interval_ms": hour }),
        ),
        (
            "/admin/v1/pipes",
            json!({ "id": "copy", "source_stream": "orders", "target_stream": "copies" }),
        ),
        (
            "/admin/v1/webhooks",
            json!({ "id": "push", "source_stream": "orders", "target_url": "https://example.com/hook", "signing_secret": "s1" }),
        ),
        (
            "/admin/v1/ingest/webhooks",
            json!({ "source": "shop", "stream": "orders", "signing_secret": "s2" }),
        ),
        (
            "/admin/v1/mcp/triggers",
            json!({ "id": "notify", "stream": "orders", "url": "https://example.com/hook", "signing_secret": "s3" }),
        ),
    ] {
        // A member that is not the leader refuses the change and can be retried elsewhere.
        let at = leader(&servers).await;
        let other = servers[(at + 1) % 3].as_ref().unwrap().http_addr;
        let refused = http
            .post(format!("http://{other}{path}"))
            .json(&body)
            .send();
        assert_eq!(refused.await.unwrap().status(), 503, "{path}");
        let (status, answer) = change(&http, &servers, None, Method::POST, path, &body).await;
        assert!((200..300).contains(&status), "{path}: {status} {answer}");
    }
    let key = json!({ "agent_id": "a", "namespace": "default", "max_cost_usd_micros": 1_000_000 });
    let made = change(
        &http,
        &servers,
        None,
        Method::POST,
        "/admin/v1/ai/keys",
        &key,
    )
    .await;
    let token = made.1["key"].as_str().unwrap().to_owned();
    let chat = json!({ "model": "chaski-echo", "messages": [{ "role": "user", "content": "x".repeat(4000) }] });
    let calls = "/ai/v1/chat/completions";
    let paid = change(&http, &servers, Some(&token), Method::POST, calls, &chat).await;
    assert_eq!(paid.0, 200, "{}", paid.1);
    let run = "/admin/v1/schedules/tick/trigger";
    let fired = change(&http, &servers, None, Method::POST, run, &json!({})).await;
    assert_eq!(
        (fired.0, &fired.1["run_number"]),
        (200, &json!(1)),
        "{}",
        fired.1
    );

    let price = json!({ "model": "m", "pricing": { "input_per_1m_usd_micros": 7, "output_per_1m_usd_micros": 9 } });
    let priced = change(
        &http,
        &servers,
        None,
        Method::PUT,
        "/admin/v1/ai/pricing",
        &price,
    )
    .await;
    assert_eq!(priced.0, 200, "{}", priced.1);
    let plan = "/admin/v1/kv/default/plan";
    for (expected, version) in [(0, 1), (1, 2)] {
        let body = json!({ "value": { "step": version }, "expected_version": expected });
        let put = change(&http, &servers, None, Method::PUT, plan, &body).await;
        assert_eq!(
            (put.0, &put.1["version"]),
            (200, &json!(version)),
            "{}",
            put.1
        );
    }

    let agents = "/admin/v1/agents";
    let worker = json!({ "agent_id": "worker", "capabilities": [{ "name": "audit" }] });
    let made = change(&http, &servers, None, Method::POST, agents, &worker).await;
    assert_eq!(made.0, 201, "{}", made.1);
    // Only the leader hands out work, so a heartbeat has to reach it.
    let beat = "/admin/v1/agents/default/worker/heartbeat";
    let at = leader(&servers).await;
    let other = servers[(at + 1) % 3].as_ref().unwrap().http_addr;
    let refused = http.post(format!("http://{other}{beat}")).json(&json!({}));
    assert_eq!(refused.send().await.unwrap().status(), 503);

    // A prompt with two versions, and a policy for rejected events.
    let prompts = "/admin/v1/prompts";
    let policies = "/admin/v1/reflection/policies";
    let policy = json!({ "source_stream": "answers", "repair_stream": "repairs" });
    for (path, body) in [
        (
            prompts,
            json!({ "name": "triage", "template": "one", "alias": "production" }),
        ),
        (prompts, json!({ "name": "triage", "template": "two" })),
        (policies, policy),
    ] {
        let done = change(&http, &servers, None, Method::POST, path, &body).await;
        assert_eq!(done.0, 201, "{path}: {}", done.1);
    }

    // A workflow and a barrier are halfway.
    let dag = json!({ "id": "report", "name": "report", "nodes": [
        { "id": "read", "action": "read" },
        { "id": "write", "action": "write", "depends_on": ["read"] },
    ] });
    let read = "/admin/v1/dags/report/nodes/read/complete";
    let write = "/admin/v1/dags/report/nodes/write/complete";
    let barrier = json!({ "id": "both", "correlation_id": "c", "target_stream": "results",
        "expected_sources": ["one", "two"] });
    let contribute = "/admin/v1/gathers/both/contribute";
    for (path, body) in [
        ("/admin/v1/dags", dag),
        (read, json!({ "output": 1 })),
        ("/admin/v1/gathers", barrier),
        (contribute, json!({ "source": "one", "payload": 1 })),
    ] {
        let done = change(&http, &servers, None, Method::POST, path, &body).await;
        assert!((200..300).contains(&done.0), "{path}: {}", done.1);
    }

    // A window has the first of two events.
    let windows = "/admin/v1/windows";
    let raw = "/v1/namespaces/default/streams/raw/events";
    let first = json!({ "id": "one", "type": "t", "partition_key": "k", "payload": 1 });
    for (path, body) in [
        (
            "/admin/v1/streams",
            json!({ "name": "raw", "schemaless": true }),
        ),
        (
            windows,
            json!({ "id": "pairs", "source_stream": "raw", "target_stream": "pairs",
                "max_items": 2, "window_ms": hour }),
        ),
        (raw, first),
    ] {
        let done = change(&http, &servers, None, Method::POST, path, &body).await;
        assert!((200..300).contains(&done.0), "{path}: {}", done.1);
    }
    agree(&http, &servers, windows, |body| {
        body["windows"][0]["pending_items"] == 1
    })
    .await;

    // One call of an agent is paid, another one is in flight.
    let budgets = "/admin/v1/budgets";
    let reserve = "/admin/v1/budgets/team/reserve";
    let settle = "/admin/v1/budgets/team/settle";
    let slow = json!({ "reservation_id": "slow", "estimated_tokens": 30, "ttl_ms": hour });
    for (path, body, expected) in [
        (
            budgets,
            json!({ "budget_id": "team", "max_tokens": 100 }),
            201,
        ),
        (
            reserve,
            json!({ "reservation_id": "paid", "estimated_tokens": 60 }),
            201,
        ),
        (
            settle,
            json!({ "reservation_id": "paid", "actual_tokens": 50 }),
            200,
        ),
        (reserve, slow.clone(), 201),
    ] {
        let done = change(&http, &servers, None, Method::POST, path, &body).await;
        assert_eq!(done.0, expected, "{path}: {}", done.1);
    }
    let at = leader(&servers).await;
    let other = servers[(at + 1) % 3].as_ref().unwrap().http_addr;
    let refused = http.post(format!("http://{other}{reserve}")).json(&slow);
    assert_eq!(refused.send().await.unwrap().status(), 503);

    // A budget is counted in one place.
    let at = leader(&servers).await;
    let other = servers[(at + 1) % 3].as_ref().unwrap().http_addr;
    let refused = http
        .post(format!("http://{other}{calls}"))
        .bearer_auth(&token)
        .json(&chat)
        .send();
    assert_eq!(refused.await.unwrap().status(), 503);

    lose_leader(&mut servers, &mut shutdown).await;
    for (path, list, id) in [
        ("/admin/v1/schedules", "schedules", "tick"),
        ("/admin/v1/pipes", "pipes", "copy"),
        ("/admin/v1/webhooks", "webhooks", "push"),
        ("/admin/v1/ingest/webhooks", "sources", "shop"),
        ("/admin/v1/mcp/triggers", "triggers", "notify"),
    ] {
        agree(&http, &servers, path, |body| {
            body[list]
                .as_array()
                .is_some_and(|all| all.len() == 1 && (all[0]["id"] == id || all[0]["source"] == id))
        })
        .await;
    }
    agree(&http, &servers, "/admin/v1/ai/keys", |body| {
        body["keys"][0]["spent_cost_usd_micros"].as_u64() > Some(0)
            && body["keys"][0]["reserved_cost_usd_micros"] == 0
    })
    .await;
    agree(&http, &servers, "/admin/v1/budgets/team", |body| {
        body["spent_tokens"] == 50 && body["reserved_tokens"] == 30
    })
    .await;
    agree(&http, &servers, agents, |body| {
        body["agents"][0]["agent_id"] == "worker" && body["agents"][0]["healthy"] == false
    })
    .await;
    let alive = change(&http, &servers, None, Method::POST, beat, &json!({})).await;
    assert_eq!(alive.0, 200, "{}", alive.1);
    let route = json!({ "capability": "audit" });
    let path = "/admin/v1/agents/route";
    let routed = change(&http, &servers, None, Method::POST, path, &route).await;
    assert_eq!(routed.1["agent_id"], "worker", "{}", routed.1);
    agree(
        &http,
        &servers,
        "/admin/v1/prompts/triage?ref=production",
        |body| body["template"] == "one",
    )
    .await;
    agree(&http, &servers, policies, |body| {
        body["policies"][0]["source_stream"] == "answers"
    })
    .await;
    let third = json!({ "name": "triage", "template": "three" });
    let third = change(&http, &servers, None, Method::POST, prompts, &third).await;
    assert_eq!(third.1["version"], 3, "{}", third.1);
    let last = json!({ "output": 2 });
    let done = change(&http, &servers, None, Method::POST, write, &last).await;
    assert_eq!(done.1["dag"]["status"], "completed", "{}", done.1);
    let last = json!({ "source": "two", "payload": 2 });
    let done = change(&http, &servers, None, Method::POST, contribute, &last).await;
    assert_eq!(done.1["status"], "completed", "{}", done.1);
    // A result that cannot be stored at once is tried again.
    agree(&http, &servers, "/admin/v1/gathers/both", |body| {
        body["emitted_sequence"] == 1
    })
    .await;
    let second = json!({ "id": "two", "type": "t", "partition_key": "k", "payload": 2 });
    let done = change(&http, &servers, None, Method::POST, raw, &second).await;
    assert!((200..300).contains(&done.0), "{}", done.1);
    agree(&http, &servers, windows, |body| {
        let window = &body["windows"][0];
        window["flushed_batches_count"] == 1 && window["accepted_count"] == 2
    })
    .await;
    let more = json!({ "reservation_id": "more", "estimated_tokens": 21 });
    let refused = change(&http, &servers, None, Method::POST, reserve, &more).await;
    assert_eq!(refused.0, 402, "{}", refused.1);
    let used = json!({ "reservation_id": "slow", "actual_tokens": 40 });
    let settled = change(&http, &servers, None, Method::POST, settle, &used).await;
    assert_eq!(settled.1["available_tokens"], 10, "{}", settled.1);
    agree(&http, &servers, "/admin/v1/ai/pricing", |body| {
        body["m"]["input_per_1m_usd_micros"] == 7
    })
    .await;
    agree(&http, &servers, plan, |body| body["value"]["step"] == 2).await;
    // Two agents that read version 2: only the first one may write.
    let body = json!({ "value": "x", "expected_version": 2 });
    let first = change(&http, &servers, None, Method::PUT, plan, &body).await;
    let second = change(&http, &servers, None, Method::PUT, plan, &body).await;
    assert_eq!((first.0, second.0), (200, 409));
    let gone = change(&http, &servers, None, Method::DELETE, plan, &json!({})).await;
    assert_eq!(gone.1["deleted"], true);
    everywhere(&http, &servers, None, plan, 404).await;
    // The next leader continues the count of runs instead of repeating run 1.
    let fired = change(&http, &servers, None, Method::POST, run, &json!({})).await;
    assert_eq!(
        (fired.0, &fired.1["run_number"]),
        (200, &json!(2)),
        "{}",
        fired.1
    );
    let gone = change(
        &http,
        &servers,
        None,
        Method::DELETE,
        "/admin/v1/pipes/copy",
        &json!({}),
    )
    .await;
    assert!((200..300).contains(&gone.0));
    agree(&http, &servers, "/admin/v1/pipes", |body| {
        body["pipes"] == json!([])
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_length_of_a_chain_survives_the_loss_of_the_leader() {
    use reqwest::Method;

    let dirs = [tempdir().unwrap(), tempdir().unwrap(), tempdir().unwrap()];
    let (mut servers, mut shutdown) = cluster(&dirs).await;
    for server in servers.iter().flatten() {
        server.broker.limit_chains(3).unwrap();
    }
    let http = reqwest::Client::new();
    let stream = json!({ "name": "talk", "schemaless": true });
    let path = "/admin/v1/streams";
    let made = change(&http, &servers, None, Method::POST, path, &stream).await;
    assert!((200..300).contains(&made.0), "{}", made.1);
    let path = "/v1/namespaces/default/streams/talk/events";
    for (id, cause, status) in [
        ("e0", "", 202),
        ("e1", "e0", 202),
        ("e2", "e1", 202),
        ("lost", "", 0),
        ("e3", "e2", 202),
        ("e4", "e3", 422),
    ] {
        if id == "lost" {
            lose_leader(&mut servers, &mut shutdown).await;
            continue;
        }
        let event = json!({ "id": id, "type": "t", "causation_id": cause, "payload": id });
        let sent = change(&http, &servers, None, Method::POST, path, &event).await;
        assert_eq!(sent.0, status, "{id}: {}", sent.1);
    }
}
