//! Every way a task can end leaves one terminal state, one terminal event and no occupied slot.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;
use std::time::Duration;

use chaski_agents::TaskState;
use chaski_core::now_ns;
use chaski_gateway_a2a::A2aStreamEvent;
use chaski_server::{RunningServer, ServerConfig, spawn_server};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::io::AsyncWriteExt as _;
use tokio::sync::{broadcast::Receiver, oneshot};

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

    async fn call(
        &self,
        method: Method,
        path: &str,
        token: Option<&str>,
        body: Value,
    ) -> (StatusCode, Value) {
        let mut request = self
            .http
            .request(method, format!("http://{}{path}", self.running.http_addr))
            .json(&body);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.unwrap();
        let status = response.status();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    async fn post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        self.call(Method::POST, path, None, body).await
    }

    async fn get(&self, path: &str) -> (StatusCode, Value) {
        self.call(Method::GET, path, None, Value::Null).await
    }

    /// Registers `agent_id` for the skill `work`.
    async fn agent(&self, agent_id: &str) {
        let (status, body) = self
            .post(
                "/admin/v1/agents",
                json!({ "agent_id": agent_id, "name": agent_id, "version": "1", "model": "m",
                    "capabilities": [{ "name": "work" }], "max_concurrency": 200,
                    "heartbeat_ttl_ms": 600_000 }),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
    }

    async fn send(&self, message_id: &str, text: &str) -> (StatusCode, Value) {
        let (status, mut body) = self
            .post(
                "/a2a/v1/message:send",
                json!({ "skill": "work", "message": {
                    "messageId": message_id, "parts": [{ "text": text }] } }),
            )
            .await;
        match body.get_mut("task") {
            Some(task) => (status, task.take()),
            None => (status, body),
        }
    }

    async fn new_task(&self, message_id: &str) -> String {
        let (status, body) = self.send(message_id, "do it").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"]["state"], "TASK_STATE_WORKING", "{body}");
        body["id"].as_str().unwrap().to_owned()
    }

    async fn transition(&self, task: &str, state: &str) -> (StatusCode, Value) {
        self.post(
            &format!("/admin/v1/tasks/{task}/transition"),
            json!({ "state": state }),
        )
        .await
    }

    /// Waits until open tasks and taken slots agree and nothing changes any more.
    async fn settle(&self) {
        let (mut last, mut calm) = ((0, 0), 0);
        for _ in 0..300 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let tasks = self.running.task_manager.list_tasks("").await;
            let open = tasks.iter().filter(|t| !t.state.is_terminal()).count();
            let now = (tasks.len(), open);
            calm = if now == last && open == self.slots().await as usize {
                calm + 1
            } else {
                0
            };
            if calm == 5 {
                return;
            }
            last = now;
        }
        panic!(
            "open tasks and taken slots differ: {last:?}, {}",
            self.slots().await
        );
    }

    async fn slots(&self) -> u32 {
        self.running.agent_registry.list("default").await[0].in_flight
    }
}

/// States of the final events of `task`: waits for the first, then a grace period for repeats.
async fn finals(events: &mut Receiver<A2aStreamEvent>, task: &str) -> Vec<Value> {
    let mut seen = Vec::new();
    loop {
        let wait = Duration::from_millis(if seen.is_empty() { 30_000 } else { 400 });
        let Ok(Ok(event)) = tokio::time::timeout(wait, events.recv()).await else {
            return seen;
        };
        if event.task_id == task && event.r#final {
            seen.push(json!(event.task.status.state));
        }
    }
}

#[tokio::test]
async fn an_assigned_task_reaches_its_agent_once() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.agent("worker").await;
    let task = node.new_task("m1").await;
    let (status, inbox) = node
        .get("/v1/namespaces/default/streams/agent.worker.tasks/events")
        .await;
    assert_eq!(status, StatusCode::OK, "{inbox}");
    let text = inbox.to_string();
    assert_eq!(text.matches("chaski.task.assigned").count(), 1, "{text}");
    assert!(text.contains(&task), "{text}");
    node.stop().await;
}

#[tokio::test]
async fn an_agent_can_refuse_a_task() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.agent("worker").await;
    let mut events = node.running.a2a_gateway.subscribe_events();
    let task = node.new_task("m1").await;
    let (status, body) = node.transition(&task, "REJECTED").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(finals(&mut events, &task).await, ["TASK_STATE_REJECTED"]);
    assert_eq!(node.slots().await, 0);
    node.stop().await;
}

#[tokio::test]
async fn success_and_cancellation_free_the_slot_and_notify_once() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.agent("worker").await;
    let mut events = node.running.a2a_gateway.subscribe_events();

    let done = node.new_task("m1").await;
    assert_eq!(node.slots().await, 1);
    assert_eq!(node.transition(&done, "COMPLETED").await.0, StatusCode::OK);
    let again = node.transition(&done, "FAILED").await.0;
    assert_eq!(again, StatusCode::CONFLICT);
    assert_eq!(finals(&mut events, &done).await, ["TASK_STATE_COMPLETED"]);
    assert_eq!(node.slots().await, 0);

    let canceled = node.new_task("m2").await;
    for _ in 0..2 {
        let path = format!("/a2a/v1/tasks/{canceled}:cancel");
        assert_eq!(node.post(&path, json!({})).await.0, StatusCode::OK);
    }
    assert_eq!(
        finals(&mut events, &canceled).await,
        ["TASK_STATE_CANCELED"]
    );
    assert_eq!(node.slots().await, 0);
    node.stop().await;
}

#[tokio::test]
async fn a_deadline_notifies_and_frees_the_slot() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.agent("worker").await;
    let mut events = node.running.a2a_gateway.subscribe_events();
    let (_, task) = node
        .post(
            "/admin/v1/tasks",
            json!({ "capability": "work", "deadline_ns": now_ns() + 3_000_000_000 }),
        )
        .await;
    assert_eq!(node.slots().await, 1);
    let id = task["task_id"].as_str().unwrap();
    assert_eq!(finals(&mut events, id).await, ["TASK_STATE_CANCELED"]);
    assert_eq!(node.slots().await, 0);
    node.stop().await;
}

#[tokio::test]
async fn a_repeated_message_does_not_repeat_the_work() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.agent("worker").await;
    let first = node.new_task("m1").await;
    assert_eq!(node.new_task("m1").await, first);
    assert_eq!(node.slots().await, 1);
    let (status, body) = node.send("m1", "something else").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(node.slots().await, 1);

    // A message may continue a task, but it cannot name one that does not exist.
    let message = |task: &str| {
        json!({ "skill": "work", "message": {
            "messageId": "m2", "taskId": task, "parts": [{ "text": "more" }] } })
    };
    let unknown = node.post("/a2a/v1/message:send", message("nope")).await;
    assert_eq!(unknown.0, StatusCode::NOT_FOUND, "{}", unknown.1);
    // Copies may also arrive at the same time.
    let send = || node.post("/a2a/v1/message:send", message(&first));
    let (a, b, c, d) = tokio::join!(send(), send(), send(), send());
    for (status, body) in [a, b, c, d, send().await] {
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["task"]["id"], json!(first));
    }
    let (_, task) = node.get(&format!("/admin/v1/tasks/{first}")).await;
    assert_eq!(task["steering_signals"].as_array().unwrap().len(), 1);
    assert_eq!(node.running.task_manager.list_tasks("").await.len(), 1);
    node.stop().await;
}

#[tokio::test]
async fn tasks_and_approvals_survive_a_restart() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.agent("worker").await;
    let done = node.new_task("m1").await;
    node.transition(&done, "COMPLETED").await;
    let waiting = node.new_task("m2").await;
    let (status, approval) = node
        .post(
            &format!("/admin/v1/tasks/{waiting}/approvals"),
            json!({ "action": "refund", "args": { "amount": 5 }, "reason": "limit" }),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{approval}");
    node.stop().await;

    let node = Node::start(dir.path()).await;
    node.agent("worker").await;
    let state =
        async |id: &str| node.get(&format!("/admin/v1/tasks/{id}")).await.1["state"].clone();
    assert_eq!(state(&done).await, "COMPLETED");
    assert_eq!(state(&waiting).await, "INPUT_REQUIRED");
    assert_eq!(node.new_task_id("m1").await, done);

    // Only the decision resumes the task, not a transition around it.
    let (status, _) = node.transition(&waiting, "WORKING").await;
    assert_eq!(status, StatusCode::CONFLICT);
    let id = approval["approval_id"].as_str().unwrap();
    let (status, body) = node
        .post(
            &format!("/admin/v1/approvals/{id}/resolve"),
            json!({ "granted": true, "expected_args_sha256": approval["args_sha256"] }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(state(&waiting).await, "WORKING");
    let mut events = node.running.a2a_gateway.subscribe_events();
    node.transition(&waiting, "COMPLETED").await;
    assert_eq!(
        finals(&mut events, &waiting).await,
        ["TASK_STATE_COMPLETED"]
    );
    assert_eq!(node.slots().await, 0);
    node.stop().await;
}

impl Node {
    async fn new_task_id(&self, message_id: &str) -> String {
        let (status, body) = self.send(message_id, "do it").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body["id"].as_str().unwrap().to_owned()
    }
}

#[tokio::test]
async fn only_the_assigned_agent_reports_on_a_task() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.agent("worker").await;
    let key = async |subject: &str, namespace: &str, role: &str, by: Option<&str>| {
        let kind = subject.split(':').next().unwrap();
        let body = json!({ "subject": subject, "kind": kind,
            "namespaces": [namespace], "roles": [role] });
        let (status, body) = node
            .call(Method::POST, "/admin/v1/auth/keys", by, body)
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        body["token"].as_str().unwrap().to_owned()
    };
    let admin = key("admin:root", "*", "admin", None).await;
    let task = node.new_task("m1").await;
    let (status, body) = node
        .call(
            Method::POST,
            "/admin/v1/auth/enforce",
            Some(&admin),
            json!({ "enforce": true }),
        )
        .await;
    assert!(status.is_success(), "{body}");
    let worker = key("agent:worker", "default", "agent", Some(&admin)).await;
    let peer = key("agent:peer", "default", "agent", Some(&admin)).await;
    let foreign = key("agent:worker", "other", "agent", Some(&admin)).await;

    let path = format!("/admin/v1/tasks/{task}/transition");
    let finish = async |token: Option<&str>| {
        node.call(Method::POST, &path, token, json!({ "state": "COMPLETED" }))
            .await
            .0
    };
    assert_eq!(finish(None).await, StatusCode::UNAUTHORIZED);
    assert_eq!(finish(Some(&peer)).await, StatusCode::FORBIDDEN);
    assert_eq!(finish(Some(&foreign)).await, StatusCode::NOT_FOUND);

    // Nobody but the broker hands out work or writes task history.
    let tenant = key("human:tenant", "default", "admin", Some(&admin)).await;
    let source = json!({ "namespace": "default", "name": "x", "schemaless": true });
    let post =
        async |path: &str, body: Value| node.call(Method::POST, path, Some(&tenant), body).await.0;
    assert_eq!(post("/admin/v1/streams", source).await, StatusCode::CREATED);
    for name in ["agent.other.tasks", "_sys.tasks"] {
        let stream = json!({ "namespace": "default", "name": name, "schemaless": true });
        let created = post("/admin/v1/streams", stream).await;
        let forked = post("/admin/v1/streams/default/x/forks", json!({ "name": name })).await;
        assert_eq!(
            (created, forked),
            (StatusCode::FORBIDDEN, StatusCode::FORBIDDEN)
        );
    }
    for stream in ["agent.worker.tasks", "_sys.tasks"] {
        let (status, body) = node
            .call(
                Method::POST,
                &format!("/v1/namespaces/default/streams/{stream}/events"),
                Some(&peer),
                json!({ "event_type": "chaski.task.assigned", "payload": { "task_id": "forged" } }),
            )
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{stream}: {body}");
    }

    // Agents read their own work only.
    let work = "/v1/namespaces/default/streams/agent.worker.tasks/events";
    for (token, expected) in [
        (&worker, StatusCode::OK),
        (&peer, StatusCode::FORBIDDEN),
        (&tenant, StatusCode::OK),
    ] {
        let (status, body) = node.call(Method::GET, work, Some(token), json!({})).await;
        assert_eq!(status, expected, "{body}");
    }

    assert_eq!(finish(Some(&worker)).await, StatusCode::OK);
    assert_eq!(node.slots().await, 0);
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn clients_that_disconnect_leave_no_task_halfway() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.agent("worker").await;
    let address = node.running.http_addr;
    // Sends a request and closes the connection a little later, at a different moment each time.
    let abandon = async |path: String, body: Value, after: u64| {
        let body = body.to_string();
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        let request = format!(
            "POST {path} HTTP/1.1\r\nhost: x\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(request.as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_micros(after)).await;
    };
    for i in 0..150_u64 {
        let message = json!({ "skill": "work", "message": { "messageId": format!("m{i}"),
            "parts": [{ "text": "x" }] } });
        abandon("/a2a/v1/message:send".into(), message, i * 20).await;
    }
    node.settle().await;
    let tasks = node.running.task_manager.list_tasks("").await;
    assert_ne!(tasks.len(), 0);
    assert_eq!(node.slots().await as usize, tasks.len());
    for (i, task) in (0_u64..).zip(&tasks) {
        let path = format!("/admin/v1/tasks/{}/transition", task.task_id);
        abandon(path, json!({ "state": "COMPLETED" }), i * 15).await;
    }
    node.settle().await;
    let live = node.running.task_manager.list_tasks("").await;
    let open = live.iter().filter(|t| !t.state.is_terminal()).count();
    assert_eq!(node.slots().await as usize, open);
    node.stop().await;
    let node = Node::start(dir.path()).await;
    for task in live {
        let restored = node.running.task_manager.get_task(&task.task_id).await;
        assert_eq!(restored.unwrap().state, task.state);
    }
    node.stop().await;
}

#[tokio::test]
async fn an_agent_can_answer_at_once() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.agent("worker").await;
    let new = json!({ "capability": "work" });
    let (_, task) = node.post("/admin/v1/tasks", new).await;
    let (status, body) = node
        .transition(task["task_id"].as_str().unwrap(), "COMPLETED")
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let broker = node.running.broker.clone();
    let tasks = node.running.task_manager.clone();
    let agent = tokio::spawn(async move {
        let (mut next, mut done) = (2, 0);
        while done < 50 {
            let work = broker.read_events("default", "agent.worker.tasks", next, 500);
            for delivery in work.await.unwrap_or_default() {
                next = delivery.sequence + 1;
                let id = delivery.event.unwrap().task_id;
                let report = tasks.transition(&id, TaskState::Completed, None, None);
                report.await.unwrap();
                done += 1;
            }
            tokio::task::yield_now().await;
        }
    });
    for i in 0..50 {
        let (status, body) = node.send(&format!("m{i}"), "x").await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    agent.await.unwrap();
    assert_eq!(node.slots().await, 0);
    node.stop().await;
}

#[tokio::test]
async fn a_streamed_message_follows_the_task_to_its_end() {
    let dir = tempdir().unwrap();
    let node = Node::start(dir.path()).await;
    node.agent("worker").await;
    let send = json!({ "jsonrpc": "2.0", "id": 7, "method": "SendStreamingMessage", "params": {
        "skill": "work", "message": { "messageId": "m1", "role": "ROLE_USER",
            "parts": [{ "text": "x" }] } } });
    let url = format!("http://{}/a2a", node.running.http_addr);
    let response = node.http.post(url).json(&send).send().await.unwrap();
    let id = node.running.task_manager.list_tasks("").await[0]
        .task_id
        .clone();
    assert_eq!(node.transition(&id, "COMPLETED").await.0, StatusCode::OK);
    let text = tokio::time::timeout(Duration::from_secs(10), response.text())
        .await
        .expect("the stream ends with the task")
        .unwrap();
    let events: Vec<Value> = text
        .lines()
        .filter_map(|l| l.strip_prefix("data: "))
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(events.iter().all(|e| e["jsonrpc"] == "2.0" && e["id"] == 7));
    assert_eq!(events[0]["result"]["task"]["id"], json!(id), "{text}");
    let last = &events.last().unwrap()["result"]["statusUpdate"];
    assert_eq!(last["status"]["state"], "TASK_STATE_COMPLETED", "{text}");
    node.stop().await;
}
