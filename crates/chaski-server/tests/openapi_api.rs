//! End-to-end HTTP test for embedded `OpenAPI` 3.1 spec (`/openapi.json`) and
//! air-gap-ready interactive API Docs (`/docs`, Issue #79).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_server::{ServerConfig, spawn_server};
use serde_json::Value;
use tempfile::tempdir;

#[tokio::test]
async fn openapi_31_spec_and_interactive_docs_e2e() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let srv = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    let base = format!("http://{}", srv.http_addr);
    let client = reqwest::Client::new();

    // 1. GET /openapi.json -> valid OpenAPI 3.1.0 with all core subsystems
    let spec: Value = client
        .get(format!("{base}/openapi.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(spec["openapi"], "3.1.0");
    let paths = spec["paths"].as_object().unwrap();
    for (path, method) in registered_routes() {
        assert!(
            !spec["paths"][&path][&method].is_null(),
            "{method} {path} is not described"
        );
    }
    assert_path_parameters(paths);
    for expected in [
        "/admin/v1/streams",
        "/v1/namespaces/{ns}/streams/{stream}/query",
        "/admin/v1/memory/search",
        "/admin/v1/schedules",
        "/admin/v1/pipes",
        "/admin/v1/sagas",
        "/ai/v1/chat/completions",
        "/mcp",
        "/a2a",
        "/admin/v1/traces/otlp",
        "/admin/v1/cluster/status",
        "/admin/v1/windows",
        "/admin/v1/gathers",
        "/admin/v1/context/compile",
        "/admin/v1/reflection/policies",
        "/admin/v1/evals/compare",
        "/admin/v1/evals/history",
        "/admin/v1/budgets",
        "/admin/v1/budgets/{id}/reserve",
        "/v1/namespaces/{ns}/streams/{stream}/outbox/flush",
        "/admin/v1/inbox/{consumer_group}/claim",
        "/admin/v1/agents/{ns}/{agent_id}/circuit",
        "/admin/v1/webhooks",
        "/admin/v1/streams/{ns}/{name}/snapshot",
        "/admin/v1/streams/{ns}/{name}/restore",
        "/admin/v1/agents/canary",
    ] {
        assert!(
            paths.contains_key(expected),
            "missing OpenAPI path {expected}"
        );
    }

    // 2. GET /docs -> self-contained HTML explorer
    let docs_resp = client.get(format!("{base}/docs")).send().await.unwrap();
    assert_eq!(docs_resp.status(), 200);
    let html = docs_resp.text().await.unwrap();
    assert!(html.contains("Chaski API Docs"));
    assert!(html.contains("/openapi.json"));

    let _ = tx.send(());
    let _ = srv.handle.await;
}

/// Reads the routes from the source, so that a new one cannot be left out of the description.
fn registered_routes() -> Vec<(String, String)> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/src")).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            continue;
        }
        let source = std::fs::read_to_string(path).unwrap();
        for route in source.split(".route(").skip(1) {
            let mut depth = 1;
            let end = route
                .find(|c| {
                    depth += i32::from(c == '(') - i32::from(c == ')');
                    depth == 0
                })
                .unwrap();
            let mut parts = route[..end].splitn(3, '"');
            let (path, handlers) = (parts.nth(1).unwrap(), parts.next().unwrap());
            let internal = path.starts_with("/internal/") || path.starts_with("/ui");
            if internal || matches!(path, "/" | "/docs" | "/openapi.json") {
                continue;
            }
            for method in ["get", "post", "put", "delete", "patch"] {
                let call = format!("{method}(");
                let mut calls = handlers.match_indices(&call);
                if calls.any(|(at, _)| {
                    !handlers[..at].ends_with(|c: char| c.is_alphanumeric() || c == '_')
                }) {
                    // OpenAPI has no notation for a parameter that spans several segments.
                    found.push((path.replace("{*", "{"), method.to_owned()));
                }
            }
        }
    }
    assert!(found.len() > 200, "only {} routes found", found.len());
    found
}

fn assert_path_parameters(paths: &serde_json::Map<String, serde_json::Value>) {
    for (path, methods) in paths {
        for (method, operation) in methods.as_object().unwrap() {
            let mut expected: Vec<_> = path
                .split('{')
                .skip(1)
                .map(|part| part.split_once('}').unwrap().0)
                .collect();
            let mut declared: Vec<_> = operation["parameters"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|p| p["in"] == "path")
                .map(|p| {
                    assert_eq!(p["required"], true, "{method} {path}");
                    assert!(p["schema"].is_object(), "{method} {path}");
                    p["name"].as_str().unwrap()
                })
                .collect();
            expected.sort_unstable();
            declared.sort_unstable();
            assert_eq!(declared, expected, "{method} {path}");
        }
    }
}
