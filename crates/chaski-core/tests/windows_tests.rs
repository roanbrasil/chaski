//! Unit & integration tests for [`CoalescingWindowEngine`]: what goes into a batch, and that a
//! restart, a crash or a refusal loses no event and counts none twice.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use chaski_core::{Broker, CoalescingWindowEngine, CreateWindowRequest, Durable, RegistryStore};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde_json::{Value, json};
use tempfile::tempdir;

/// Keeps every version that was written, so that a test can go back to one.
#[derive(Debug, Default)]
struct Memory(Mutex<HashMap<String, Vec<Vec<u8>>>>);

impl RegistryStore for Memory {
    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        let all = self.0.lock().unwrap();
        Ok(all.get(key).and_then(|versions| versions.last().cloned()))
    }
    fn write(&self, key: &str, value: &[u8]) -> Result<(), String> {
        let mut all = self.0.lock().unwrap();
        all.entry(key.into()).or_default().push(value.into());
        Ok(())
    }
}

async fn open(dir: &Path, store: &Arc<Memory>) -> (Arc<Broker>, CoalescingWindowEngine) {
    let mut broker = Broker::open(dir);
    // The work in progress of an earlier broker ends first. It waits for the disk.
    for _ in 0..3000 {
        if broker.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        broker = Broker::open(dir);
    }
    let broker = broker.unwrap();
    let engine = CoalescingWindowEngine::new(Arc::clone(&broker))
        .with_durable(Durable::new(store.clone(), "windows"))
        .unwrap();
    (broker, engine)
}

/// A window `w` from `in` to `out` that ends only by its number of items, unless `more` says so.
fn window(max_items: usize, more: &Value) -> CreateWindowRequest {
    let mut body = json!({ "id": "w", "source_stream": "in", "target_stream": "out",
        "max_items": max_items, "window_ms": 3_600_000 });
    let more = more.as_object().unwrap().clone();
    body.as_object_mut().unwrap().extend(more);
    serde_json::from_value(body).unwrap()
}

fn stream(broker: &Broker, name: &str, partitions: u32) {
    let mut cfg = StreamConfig::new("default", name);
    cfg.schemaless = true;
    cfg.partitions = partitions;
    broker.create_stream(cfg).unwrap();
}

fn event(id: &str, key: &str, payload: &Value) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id: id.to_owned(),
        event_type: "sensor.temp".to_owned(),
        partition_key: key.to_owned(),
        payload: Bytes::from(payload.to_string()),
        ..Default::default()
    }
}

/// Publishes the events `ids` with five keys, some of them in one batch.
async fn publish(broker: &Broker, ids: std::ops::Range<u32>) {
    let mut events: Vec<_> = ids
        .map(|i| event(&format!("e{i}"), &format!("k{}", i % 5), &json!({ "i": i })))
        .collect();
    let rest = events.split_off(events.len() / 2);
    for event in events {
        broker.publish("default", "in", event).await.unwrap();
    }
    let stored = broker.publish_batch("default", "in", rest).await;
    assert!(stored.error.is_none());
}

/// Waits until the window has seen `count` events.
async fn wait_for(engine: &CoalescingWindowEngine, count: u64) {
    for _ in 0..500 {
        let rule = &engine.list(None)[0];
        if rule.accepted_count + rule.dropped_noise_count >= count {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{:?} never saw {count} events", engine.list(None));
}

/// Waits until `count` batches are stored.
async fn wait_for_batches(broker: &Broker, count: usize) -> Vec<Value> {
    for _ in 0..500 {
        let all = batches(broker).await;
        if all.len() >= count {
            assert_eq!(all.len(), count);
            return all;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("there were never {count} batches");
}

/// Lets the time pass until `now`. A pass that has not ended yet comes first.
async fn wait_for_end(engine: &CoalescingWindowEngine, now: i64) {
    for _ in 0..500 {
        match engine.tick_flush(now).await.len() {
            0 => tokio::time::sleep(Duration::from_millis(20)).await,
            flushed => return assert_eq!(flushed, 1),
        }
    }
    panic!("the window never ended");
}

async fn batches(broker: &Broker) -> Vec<Value> {
    let all = broker.read_all_events("default", "out", 10_000).await;
    all.map(|all| all.events)
        .unwrap_or_default()
        .iter()
        .map(|d| serde_json::from_slice(&d.event.as_ref().unwrap().payload).unwrap())
        .collect()
}

/// Checks that the batches hold the events `0..count`, each once.
async fn assert_each_once(broker: &Broker, count: u32) {
    let mut found: Vec<u64> = Vec::new();
    for batch in batches(broker).await {
        let items = batch["items"].as_array().unwrap();
        found.extend(items.iter().map(|item| item["i"].as_u64().unwrap()));
    }
    found.sort_unstable();
    assert_eq!(found, (0..u64::from(count)).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_batch_has_the_last_item_of_each_kind_and_no_noise() {
    let dir = tempdir().unwrap();
    let (broker, engine) = open(dir.path(), &Arc::default()).await;
    stream(&broker, "in", 1);
    assert!(
        engine
            .create(window(3, &json!({ "target_stream": "in" })))
            .await
            .is_err()
    );
    engine.start();
    let rules = json!({
        "event_type_filter": "sensor.*",
        "filters": [{ "path": "severity", "op": "eq", "value": "high" }],
        "dedup_by_field": "sensor_id",
        "output_event_type": "telemetry.batch.ready",
    });
    engine.create(window(3, &rules)).await.unwrap();

    let read =
        |sensor: &str, temp: u32| json!({ "sensor_id": sensor, "severity": "high", "temp": temp });
    let mut ping = event("n2", "rack", &read("s0", 1));
    ping.event_type = "debug.ping".to_owned();
    for event in [
        event(
            "n1",
            "rack",
            &json!({ "sensor_id": "s0", "severity": "low" }),
        ),
        ping,
        event("g1", "rack", &read("s1", 85)),
        event("g1-again", "rack", &read("s1", 92)),
        event("g2", "rack", &read("s2", 88)),
        event("other", "shelf", &read("s1", 20)),
        event("g3", "rack", &read("s3", 95)),
    ] {
        broker.publish("default", "in", event).await.unwrap();
    }
    wait_for(&engine, 7).await;

    let out = wait_for_batches(&broker, 1).await;
    let batch = &out[0];
    assert_eq!(
        (&batch["count"], &batch["key"]),
        (&json!(3), &json!("rack"))
    );
    assert_eq!(
        (&batch["dropped_noise"], &batch["deduplicated"]),
        (&json!(2), &json!(1))
    );
    assert_eq!(batch["items"][0]["temp"], 92);
    assert_eq!(batch["event_ids"], json!(["g1-again", "g2", "g3"]));

    // What is left goes out on request, also when it was published a moment ago.
    let late = event("late", "shelf", &read("s9", 1));
    broker.publish("default", "in", late).await.unwrap();
    let flushed = engine.flush_window("w").await.unwrap();
    assert_eq!((flushed.len(), flushed[0].item_count), (1, 2));
    let rule = &engine.list(None)[0];
    assert_eq!((rule.flushed_batches_count, rule.pending_items), (2, 0));
    assert!(engine.flush_window("unknown").await.is_err());
}

#[tokio::test]
async fn open_windows_survive_a_restart() {
    let dir = tempdir().unwrap();
    let store = Arc::default();
    {
        let (broker, engine) = open(dir.path(), &store).await;
        stream(&broker, "in", 3);
        publish(&broker, 1_000..1_010).await;
        engine.create(window(7, &json!({}))).await.unwrap();
        engine.start();
        publish(&broker, 0..100).await;
        wait_for(&engine, 100).await;
    }
    {
        // Stored while nothing collects.
        let (broker, _) = open(dir.path(), &store).await;
        publish(&broker, 100..203).await;
    }
    let (broker, engine) = open(dir.path(), &store).await;
    engine.start();
    wait_for(&engine, 203).await;
    // Five keys with forty events or one more.
    let full = wait_for_batches(&broker, 25).await;
    assert!(full.iter().all(|batch| batch["count"] == 7));
    engine.flush_window("w").await.unwrap();
    assert_each_once(&broker, 203).await;
}

/// The position of the consumer group was not saved before a crash.
#[tokio::test]
async fn events_that_are_read_again_count_once() {
    let dir = tempdir().unwrap();
    let store = Arc::default();
    {
        let (broker, engine) = open(dir.path(), &store).await;
        stream(&broker, "in", 1);
        engine.create(window(4, &json!({}))).await.unwrap();
        engine.start();
        publish(&broker, 0..50).await;
        wait_for(&engine, 50).await;
    }
    let (broker, engine) = open(dir.path(), &store).await;
    broker
        .reset_cursor("default", "in", "window:w", 0, 0)
        .await
        .unwrap();
    engine.start();
    publish(&broker, 50..60).await;
    wait_for(&engine, 60).await;
    engine.flush_window("w").await.unwrap();
    assert_each_once(&broker, 60).await;
    assert_eq!(engine.list(None)[0].accepted_count, 60);
}

/// Batches were published, but a crash came before that was saved.
#[tokio::test]
async fn a_batch_that_is_published_again_is_stored_once() {
    let dir = tempdir().unwrap();
    let store = Arc::new(Memory::default());
    {
        let (broker, engine) = open(dir.path(), &store).await;
        stream(&broker, "in", 1);
        engine.create(window(100, &json!({}))).await.unwrap();
        publish(&broker, 0..20).await;
        assert_eq!(engine.flush_window("w").await.unwrap().len(), 5);
    }
    let last = store.0.lock().unwrap().get_mut("windows").unwrap().pop();
    assert!(last.is_some());
    let (broker, engine) = open(dir.path(), &store).await;
    let before = &engine.list(None)[0];
    assert_eq!(
        (before.flushed_batches_count, before.pending_items),
        (0, 20)
    );
    assert_eq!(engine.tick_flush(0).await.len(), 5);
    let after = &engine.list(None)[0];
    assert_eq!((after.flushed_batches_count, after.pending_items), (5, 0));
    assert_eq!(batches(&broker).await.len(), 5);
    assert_each_once(&broker, 20).await;
}

#[tokio::test]
async fn a_window_ends_after_quiet_time_or_its_whole_length() {
    const MS: i64 = 1_000_000;
    let dir = tempdir().unwrap();
    let (broker, engine) = open(dir.path(), &Arc::default()).await;
    stream(&broker, "in", 1);
    // The names that the CLI and the SDKs use.
    let request = json!({ "id": "w", "source_stream": "in", "target_stream": "out",
        "max_events": 50, "max_wait_ms": 600_000, "debounce_ms": 60_000 });
    let rule = engine
        .create(serde_json::from_value(request).unwrap())
        .await
        .unwrap();
    assert_eq!((rule.max_items, rule.window_ms), (50, 600_000));
    engine.start();
    publish(&broker, 0..1).await;
    wait_for(&engine, 1).await;
    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap();
    assert!(engine.tick_flush(now + 30_000 * MS).await.is_empty());
    wait_for_end(&engine, now + 61_000 * MS).await;

    // Quiet time cannot make a window longer than its whole length.
    let longer = window(50, &json!({ "window_ms": 1_000, "debounce_ms": 60_000 }));
    engine.create(longer).await.unwrap();
    publish(&broker, 1..2).await;
    wait_for(&engine, 1).await;
    wait_for_end(&engine, now + 30_000 * MS).await;
    assert_each_once(&broker, 2).await;
}

#[tokio::test]
async fn events_of_a_batch_that_can_never_be_stored_go_to_the_dead_letters() {
    let dir = tempdir().unwrap();
    let (broker, engine) = open(dir.path(), &Arc::default()).await;
    stream(&broker, "in", 1);
    let refused = json!({ "target_stream": "not a/valid name" });
    engine.create(window(2, &refused)).await.unwrap();
    engine.start();
    for i in 0..2 {
        let event = event(&format!("e{i}"), "k", &json!({ "i": i }));
        broker.publish("default", "in", event).await.unwrap();
    }
    wait_for(&engine, 2).await;
    assert!(engine.flush_window("w").await.unwrap().is_empty());
    let dead = broker.read_all_events("default", "in.dlq", 10).await;
    let dead = dead.unwrap().events;
    assert_eq!(dead.len(), 2);
    let headers = &dead[0].event.as_ref().unwrap().headers;
    assert_eq!(headers["x-chaski-dlq-group"], "window:w");
    let rule = &engine.list(None)[0];
    assert_eq!((rule.progress.rejected_count, rule.pending_items), (2, 0));
}

#[tokio::test]
async fn a_new_stream_with_the_same_name_starts_from_its_first_event() {
    let dir = tempdir().unwrap();
    let (broker, engine) = open(dir.path(), &Arc::default()).await;
    stream(&broker, "in", 1);
    engine.create(window(100, &json!({}))).await.unwrap();
    engine.start();
    publish(&broker, 90..100).await;
    wait_for(&engine, 10).await;
    broker.delete_stream("default", "in").await.unwrap();
    stream(&broker, "in", 1);
    publish(&broker, 0..5).await;
    wait_for(&engine, 15).await;
    engine.flush_window("w").await.unwrap();
    assert_each_once(&broker, 5).await;
}
