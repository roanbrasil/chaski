//! Paging through the events of a stream over HTTP (#286).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeSet;

use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

const EVENTS: usize = 250;

#[tokio::test]
async fn cursor_returns_every_event_of_a_partitioned_stream_once() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (_tx, rx) = tokio::sync::oneshot::channel::<()>();
    let srv = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    let base = format!("http://{}", srv.http_addr);
    let events = format!("{base}/v1/namespaces/default/streams/orders/events");
    let client = reqwest::Client::new();

    let created = client
        .post(format!("{base}/admin/v1/streams"))
        .json(&json!({ "name": "orders", "partitions": 4, "schemaless": true }));
    assert_eq!(created.send().await.unwrap().status(), 201);
    let publish = async |i: usize| {
        let request = client.post(&events).json(&json!({
            "id": format!("e{i}"), "source": "test", "type": "order.created",
            "partition_key": format!("k{i}"), "payload": { "i": i },
        }));
        assert_eq!(request.send().await.unwrap().status(), 202);
    };
    let read = async |query: &[(&str, &str)]| {
        let query: Vec<String> = query.iter().map(|(k, v)| format!("{k}={v}")).collect();
        let url = format!("{events}?{}", query.join("&"));
        let response = client.get(url).send().await.unwrap();
        let status = response.status().as_u16();
        (status, response.json::<Value>().await.unwrap())
    };
    for i in 0..EVENTS {
        publish(i).await;
    }

    let mut ids = BTreeSet::new();
    let (status, mut page) = read(&[("limit", "40")]).await;
    assert_eq!(status, 200);
    loop {
        for event in page["events"].as_array().unwrap() {
            assert!(ids.insert(event["id"].as_str().unwrap().to_owned()));
        }
        if page["has_more"] == false {
            break;
        }
        let cursor = page["next_cursor"].as_str().unwrap().to_owned();
        (_, page) = read(&[("limit", "40"), ("cursor", &cursor)]).await;
    }
    assert_eq!(ids.len(), EVENTS);

    // The last cursor waits for new events.
    let cursor = page["next_cursor"].as_str().unwrap().to_owned();
    publish(EVENTS).await;
    let (_, page) = read(&[("cursor", &cursor)]).await;
    assert_eq!(page["events"].as_array().unwrap().len(), 1);
    assert_eq!(page["events"][0]["id"], format!("e{EVENTS}"));

    // Requests without a cursor work as before.
    let (status, page) = read(&[("from_sequence", "2"), ("limit", "500")]).await;
    assert_eq!(status, 200);
    let rest = page["events"].as_array().unwrap();
    assert_eq!(rest.len(), EVENTS + 1 - 4);
    assert!(rest.iter().all(|e| e["sequence"].as_u64() >= Some(2)));

    for bad in ["", "7", "4:1", "0:1,0:2"] {
        let (status, _) = read(&[("cursor", bad)]).await;
        assert_eq!(status, 400, "{bad}");
    }
    let (status, _) = read(&[("cursor", &cursor), ("from_sequence", "1")]).await;
    assert_eq!(status, 400);
}
