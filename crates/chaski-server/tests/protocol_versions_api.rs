//! The versions of MCP and A2A in the quickstart guide are the ones the server speaks, and it
//! refuses any other.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;

use chaski_gateway_mcp::{
    HEADER_MISMATCH, SUPPORTED_PROTOCOL_VERSIONS, UNSUPPORTED_PROTOCOL_VERSION,
};
use chaski_server::{RunningServer, ServerConfig, spawn_server};
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};
use tokio::sync::oneshot;

const MCP_META: &str = "io.modelcontextprotocol/protocolVersion";
const A2A_VERSION_NOT_SUPPORTED: i32 = -32009;

/// Versions of `protocol` in the table of the quickstart guide, in order.
fn documented(protocol: &str) -> Vec<String> {
    let guide = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/guides/quickstart.md");
    let guide = std::fs::read_to_string(guide).unwrap();
    let (_, table) = guide.split_once("### Protocol versions").unwrap();
    let versions: Vec<String> = table
        .lines()
        .filter_map(|line| {
            let mut cells = line.strip_prefix('|')?.split('|').map(str::trim);
            (cells.next()? == protocol).then(|| cells.next().unwrap().trim_matches('`').to_owned())
        })
        .collect();
    assert!(!versions.is_empty(), "no {protocol} version in the guide");
    versions
}

async fn start() -> (RunningServer, String, oneshot::Sender<()>, TempDir) {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (tx, rx) = oneshot::channel::<()>();
    let server = spawn_server(cfg, async move { rx.await.unwrap_or(()) })
        .await
        .unwrap();
    let base = format!("http://{}", server.http_addr);
    (server, base, tx, dir)
}

/// Lists the tools, naming a version in the header, in `_meta`, in both or in neither.
async fn list_tools(base: &str, header: Option<&str>, meta: Option<&str>) -> (StatusCode, Value) {
    let mut params = json!({});
    if let Some(version) = meta {
        params["_meta"] = json!({ MCP_META: version });
    }
    let mut request = Client::new().post(format!("{base}/mcp")).json(&json!({
        "jsonrpc": "2.0", "id": 7, "method": "tools/list", "params": params
    }));
    if let Some(version) = header {
        request = request.header("MCP-Protocol-Version", version);
    }
    let response = request.send().await.unwrap();
    (response.status(), response.json().await.unwrap())
}

#[tokio::test]
async fn mcp_speaks_exactly_the_documented_versions() {
    let (server, base, stop, _dir) = start().await;
    let versions = documented("MCP");
    assert_eq!(versions, SUPPORTED_PROTOCOL_VERSIONS);

    let discovered: Value = Client::new()
        .post(format!("{base}/mcp"))
        .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "server/discover" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(discovered["result"]["supportedVersions"], json!(versions));

    for version in &versions {
        for (header, meta) in [
            (Some(version.as_str()), None),
            (None, Some(version.as_str())),
            (Some(version.as_str()), Some(version.as_str())),
        ] {
            let (status, body) = list_tools(&base, header, meta).await;
            assert_eq!(status, StatusCode::OK, "{version}: {body}");
            assert!(body["result"]["tools"].is_array(), "{version}: {body}");
        }
    }
    let (status, body) = list_tools(&base, None, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    for version in ["2024-11-05", "2099-01-01", "latest"] {
        for (header, meta) in [(Some(version), None), (None, Some(version))] {
            let (status, body) = list_tools(&base, header, meta).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{version}: {body}");
            assert_eq!(body["id"], 7);
            assert_eq!(body["error"]["code"], UNSUPPORTED_PROTOCOL_VERSION);
            assert_eq!(body["error"]["data"]["supported"], json!(versions));
            assert_eq!(body["error"]["data"]["requested"], version);
        }
    }
    let (status, body) = list_tools(&base, Some(&versions[0]), Some(&versions[1])).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["code"], HEADER_MISMATCH);

    // `initialize` offers a version instead of refusing the one that the client named.
    for version in ["2025-11-25", "2024-11-05"] {
        let answer: Value = Client::new()
            .post(format!("{base}/mcp"))
            .json(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "initialize",
                "params": { "protocolVersion": version }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            answer["result"]["protocolVersion"], "2025-11-25",
            "{answer}"
        );
    }

    let _ = stop.send(());
    server.handle.await.unwrap().unwrap();
}

/// Sends a message on `path`, naming a version if there is one.
async fn send_message(base: &str, path: &str, version: Option<&str>) -> (StatusCode, Value) {
    let message = json!({
        "skill": "general.assist",
        "message": { "role": "user", "parts": [{ "text": "Hello" }] }
    });
    let body = if path == "/a2a" {
        json!({ "jsonrpc": "2.0", "id": 7, "method": "SendMessage", "params": message })
    } else {
        message
    };
    let mut request = Client::new().post(format!("{base}{path}")).json(&body);
    if let Some(version) = version {
        request = request.header("A2A-Version", version);
    }
    let response = request.send().await.unwrap();
    (response.status(), response.json().await.unwrap())
}

#[tokio::test]
async fn a2a_speaks_exactly_the_documented_versions() {
    let (server, base, stop, _dir) = start().await;
    let versions = documented("A2A");

    let card: Value = reqwest::get(format!("{base}/.well-known/agent-card.json"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(card["protocolVersion"], versions[0], "{card}");

    let accepted = versions.iter().map(|v| Some(v.as_str())).chain([None]);
    for version in accepted {
        let (status, body) = send_message(&base, "/a2a", version).await;
        assert_eq!(status, StatusCode::OK, "{version:?}: {body}");
        assert!(
            body["result"]["task"]["id"].is_string(),
            "{version:?}: {body}"
        );
        let (status, body) = send_message(&base, "/a2a/v1/message:send", version).await;
        assert_eq!(status, StatusCode::OK, "{version:?}: {body}");
        assert!(body["task"]["id"].is_string(), "{version:?}: {body}");
    }

    // The refusal names every version the server accepts, so a new one must reach the guide.
    let offered = format!("use {}", versions.join(" or "));
    for version in ["0.2", "1.1", "2.0", "latest"] {
        let (_, body) = send_message(&base, "/a2a", Some(version)).await;
        assert_eq!(body["id"], 7);
        assert_eq!(body["error"]["code"], A2A_VERSION_NOT_SUPPORTED, "{body}");
        let message = body["error"]["message"].as_str().unwrap();
        assert!(message.ends_with(&offered), "{message}");

        for path in ["/a2a/v1/message:send", "/a2a/v1/message:stream"] {
            let (status, body) = send_message(&base, path, Some(version)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path} {version}: {body}");
            assert!(body.to_string().contains("VERSION_NOT_SUPPORTED"), "{body}");
        }
    }
    // Every other REST route checks the version too, before it looks for the task.
    for (method, path) in [
        (Method::GET, "tasks"),
        (Method::GET, "tasks/none"),
        (Method::GET, "tasks/none:subscribe"),
        (Method::POST, "tasks/none:cancel"),
        (Method::GET, "tasks/none/pushNotificationConfig"),
        (Method::POST, "tasks/none/pushNotificationConfig"),
    ] {
        let url = format!("{base}/a2a/v1/{path}");
        let request = Client::new()
            .request(method, url)
            .header("A2A-Version", "9.9");
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{path}");
        let body = response.text().await.unwrap();
        assert!(body.contains("VERSION_NOT_SUPPORTED"), "{path}: {body}");
    }
    for version in &versions {
        let request = Client::new().get(format!("{base}/a2a/v1/tasks"));
        let response = request.header("A2A-Version", version).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{version}");
    }
    let tasks: Value = reqwest::get(format!("{base}/a2a/v1/tasks"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // Two for each accepted version and two without a version: refused messages left no task.
    let expected = 2 * (versions.len() + 1);
    assert_eq!(tasks["tasks"].as_array().unwrap().len(), expected);

    let _ = stop.send(());
    server.handle.await.unwrap().unwrap();
}
