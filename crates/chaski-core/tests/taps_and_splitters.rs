//! Wire taps and splitters work from the log of their source stream.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chaski_core::{Broker, Durable, MessageSplitterEngine, RegistryStore, WireTapEngine};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde_json::{Value, json};
use tempfile::tempdir;

#[derive(Debug, Default)]
struct Memory(Mutex<HashMap<String, Vec<u8>>>);

impl RegistryStore for Memory {
    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(self.0.lock().unwrap().get(key).cloned())
    }
    fn write(&self, key: &str, value: &[u8]) -> Result<(), String> {
        self.0.lock().unwrap().insert(key.into(), value.into());
        Ok(())
    }
}

async fn open(
    dir: &Path,
    store: &Arc<Memory>,
) -> (Arc<Broker>, WireTapEngine, MessageSplitterEngine) {
    let mut broker = Broker::open(dir);
    // The work in progress of an earlier broker ends first.
    for _ in 0..200 {
        if broker.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        broker = Broker::open(dir);
    }
    let broker = broker.unwrap();
    let taps = WireTapEngine::new(Arc::clone(&broker))
        .with_durable(Durable::new(store.clone(), "wiretaps"))
        .unwrap();
    let splitters = MessageSplitterEngine::new(Arc::clone(&broker))
        .with_durable(Durable::new(store.clone(), "splitters"))
        .unwrap();
    (broker, taps, splitters)
}

fn stream(broker: &Broker, name: &str) {
    let mut cfg = StreamConfig::new("default", name);
    cfg.schemaless = true;
    broker.create_stream(cfg).unwrap();
}

async fn publish(broker: &Broker, stream: &str, id: &str, payload: Value) {
    let event = CloudEventEnvelope {
        id: id.to_owned(),
        event_type: "test".to_owned(),
        payload: payload.to_string().into(),
        ..Default::default()
    };
    broker.publish("default", stream, event).await.unwrap();
}

async fn ids(broker: &Broker, stream: &str) -> Vec<String> {
    let page = broker.read_all_events("default", stream, 10_000).await;
    let events = page.map(|page| page.events).unwrap_or_default();
    events.into_iter().map(|d| d.event.unwrap().id).collect()
}

async fn wait_for(broker: &Broker, stream: &str, expected: &[&str]) {
    let mut found = Vec::new();
    for _ in 0..500 {
        found = ids(broker, stream).await;
        if found.len() >= expected.len() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    found.sort();
    assert_eq!(found, expected, "{stream}");
}

async fn wait_for_position(broker: &Broker, stream: &str, group: &str) {
    let end = broker.end_offsets("default", stream).await.unwrap()[&0];
    for _ in 0..500 {
        let known = broker.get_consumer_group("default", stream, group);
        if known.is_ok_and(|g| g.committed_offsets.get(&0).is_some_and(|at| *at >= end)) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{group} never reached {end}");
}

fn tap(id: &str, source: &str, target: &str) -> chaski_core::CreateWireTapRequest {
    serde_json::from_value(json!({ "id": id, "source_stream": source, "tap_stream": target }))
        .unwrap()
}

fn splitter() -> chaski_core::CreateSplitterRequest {
    serde_json::from_value(json!({
        "id": "s", "source_stream": "in", "target_stream": "items", "array_field": "items",
    }))
    .unwrap()
}

#[tokio::test]
async fn rules_go_on_after_a_restart_and_store_repetitions_once() {
    let dir = tempdir().unwrap();
    let store = Arc::default();
    {
        let (broker, taps, splitters) = open(dir.path(), &store).await;
        stream(&broker, "in");
        publish(&broker, "in", "before", json!({ "items": [0] })).await;
        taps.create(tap("t", "in", "copies")).await.unwrap();
        splitters.create(splitter()).await.unwrap();
        taps.start();
        splitters.start();
        publish(&broker, "in", "a", json!({ "items": [1, 2] })).await;
        wait_for_position(&broker, "in", "tap:t").await;
        wait_for_position(&broker, "in", "split:s").await;
    }
    let (broker, taps, splitters) = open(dir.path(), &store).await;
    // Nothing works yet, as while the broker is stopped.
    publish(&broker, "in", "b", json!({ "items": [3] })).await;
    for group in ["tap:t", "split:s"] {
        // Event "a" is read again, as after a crash.
        broker
            .reset_cursor("default", "in", group, 0, 2)
            .await
            .unwrap();
    }
    taps.start();
    splitters.start();
    wait_for_position(&broker, "in", "tap:t").await;
    wait_for_position(&broker, "in", "split:s").await;
    wait_for(&broker, "copies", &["tap:t:a", "tap:t:b"]).await;
    wait_for(
        &broker,
        "items",
        &["split:s:a:0", "split:s:a:1", "split:s:b:0"],
    )
    .await;
}

#[tokio::test]
async fn wire_taps_in_a_circle_copy_an_event_once() {
    let dir = tempdir().unwrap();
    let (broker, taps, _) = open(dir.path(), &Arc::default()).await;
    stream(&broker, "a");
    stream(&broker, "b");
    taps.create(tap("ab", "a", "b")).await.unwrap();
    taps.create(tap("ba", "b", "a")).await.unwrap();
    taps.start();
    publish(&broker, "a", "e", json!({})).await;
    wait_for(&broker, "a", &["e", "tap:ba:tap:ab:e"]).await;
    wait_for_position(&broker, "a", "tap:ab").await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    wait_for(&broker, "a", &["e", "tap:ba:tap:ab:e"]).await;
    wait_for(&broker, "b", &["tap:ab:e"]).await;
}

#[tokio::test]
async fn a_refused_child_does_not_hold_up_the_others() {
    let dir = tempdir().unwrap();
    let (broker, _, splitters) = open(dir.path(), &Arc::default()).await;
    stream(&broker, "in");
    stream(&broker, "items");
    // Another event has the ID of the second child.
    publish(&broker, "items", "split:s:a:1", json!("other")).await;
    splitters.create(splitter()).await.unwrap();
    splitters.start();
    publish(&broker, "in", "a", json!({ "items": [1, 2, 3] })).await;
    publish(&broker, "in", "b", json!({ "items": [4] })).await;
    let all = ["split:s:a:0", "split:s:a:1", "split:s:a:2", "split:s:b:0"];
    wait_for(&broker, "items", &all).await;
    for _ in 0..500 {
        if !ids(&broker, "in.dlq").await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(ids(&broker, "in.dlq").await.len(), 1);
    wait_for_position(&broker, "in", "split:s").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let rule = &splitters.list()[0];
    assert_eq!((rule.split_parents, rule.emitted_children), (2, 3));
    assert_eq!(rule.progress.rejected_count, 1);
}
