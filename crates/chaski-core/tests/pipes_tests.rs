//! Unit & integration tests for Declarative Event Pipes (`EventPipeEngine`).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use chaski_core::{
    Broker, CreatePipeRequest, Durable, EventPipeEngine, FieldFilter, FilterOp, RegistryStore,
};
use chaski_log::StreamConfig;
use chaski_proto::v1::{CloudEventEnvelope, Delivery};
use serde_json::json;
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

async fn open(dir: &Path, store: &Arc<Memory>) -> (Arc<Broker>, Arc<EventPipeEngine>) {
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
    let engine = EventPipeEngine::new(Arc::clone(&broker))
        .with_durable(Durable::new(store.clone(), "pipes"))
        .unwrap();
    (broker, Arc::new(engine))
}

fn pipe(id: &str, source: &str, target: &str) -> CreatePipeRequest {
    serde_json::from_value(json!({ "id": id, "source_stream": source, "target_stream": target }))
        .unwrap()
}

fn stream(broker: &Broker, name: &str, partitions: u32) {
    let mut cfg = StreamConfig::new("default", name);
    cfg.schemaless = true;
    cfg.partitions = partitions;
    broker.create_stream(cfg).unwrap();
}

fn event(i: u32) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id: format!("e{i:04}"),
        partition_key: format!("k{}", i % 20),
        event_type: "test".to_owned(),
        payload: Bytes::from(json!({ "i": i }).to_string()),
        ..Default::default()
    }
}

/// Waits until `stream` holds `count` events and returns them.
async fn wait_for(broker: &Broker, stream: &str, count: usize) -> Vec<Delivery> {
    for _ in 0..500 {
        if let Ok(all) = broker.read_all_events("default", stream, 10_000).await
            && all.events.len() >= count
        {
            assert_eq!(all.events.len(), count, "{stream}");
            return all.events;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{stream} never held {count} events");
}

/// Waits until the position of `group` covers every event of a stream with one partition.
async fn wait_for_position(broker: &Broker, stream: &str, group: &str) {
    let end = broker.end_offsets("default", stream).await.unwrap()[&0];
    for _ in 0..500 {
        let group = broker.get_consumer_group("default", stream, group).unwrap();
        if group.committed_offsets.get(&0).is_some_and(|at| *at >= end) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{group} never reached {end}");
}

#[tokio::test]
async fn event_pipes_route_wildcard_filter_enrich_and_block_loops() {
    let dir = tempdir().unwrap();
    let (broker, engine) = open(dir.path(), &Arc::default()).await;
    engine.start();
    stream(&broker, "intake.cases", 1);

    // Self-loop pipe is rejected
    assert!(
        engine
            .create(pipe("loop", "orders", "orders"))
            .await
            .is_err()
    );

    let pipe = engine
        .create(CreatePipeRequest {
            event_type_filter: Some("billing.*".to_owned()),
            filters: vec![FieldFilter {
                path: "amount".to_owned(),
                op: FilterOp::Gte,
                value: json!(200),
            }],
            override_event_type: Some("escalation.triggered".to_owned()),
            add_headers: BTreeMap::from([("x-tier".to_owned(), "vip".to_owned())]),
            max_hops: 2,
            ..pipe(
                "high-value-billing",
                "intake.cases",
                "escalation.high_value",
            )
        })
        .await
        .unwrap();
    assert_eq!(pipe.id, "high-value-billing");

    let case = |id: &str, amount: u32, hop_count| CloudEventEnvelope {
        id: id.to_owned(),
        event_type: "billing.refund.requested".to_owned(),
        correlation_id: "case".to_owned(),
        hop_count,
        payload: Bytes::from(json!({ "amount": amount }).to_string()),
        ..Default::default()
    };
    // Too small, then stopped by the hop limit, then forwarded.
    for event in [
        case("ev-101", 25, 0),
        case("ev-102", 999, 2),
        case("ev-100", 480, 0),
    ] {
        broker
            .publish("default", "intake.cases", event)
            .await
            .unwrap();
    }

    let forwarded = wait_for(&broker, "escalation.high_value", 1).await;
    let ev = forwarded[0].event.as_ref().unwrap();
    assert_eq!(ev.id, "pipe:high-value-billing:ev-100");
    assert_eq!(ev.event_type, "escalation.triggered");
    assert_eq!(ev.causation_id, "ev-100");
    assert_eq!(ev.hop_count, 1);
    assert_eq!(ev.headers.get("x-tier").map(String::as_str), Some("vip"));
}

#[tokio::test]
async fn a_pipe_goes_on_after_a_restart_and_keeps_the_order_of_each_key() {
    let dir = tempdir().unwrap();
    let store = Arc::default();
    {
        let (broker, engine) = open(dir.path(), &store).await;
        stream(&broker, "in", 4);
        broker.publish("default", "in", event(9_999)).await.unwrap();
        engine.create(pipe("p", "in", "out")).await.unwrap();
        // Nothing runs yet, as if the broker had stopped right after these publications.
        for i in 0..700 {
            broker.publish("default", "in", event(i)).await.unwrap();
        }
    }
    {
        let (broker, engine) = open(dir.path(), &store).await;
        engine.start();
        wait_for(&broker, "out", 700).await;
    }
    let (broker, engine) = open(dir.path(), &store).await;
    engine.start();
    for i in 700..800 {
        broker.publish("default", "in", event(i)).await.unwrap();
    }
    // The event from before the pipe is not there.
    let out = wait_for(&broker, "out", 800).await;
    let mut last: HashMap<String, (u64, String)> = HashMap::new();
    let mut in_log_order: Vec<_> = out
        .into_iter()
        .map(|d| (d.sequence, d.event.unwrap()))
        .collect();
    in_log_order.sort_by_key(|(sequence, _)| *sequence);
    for (sequence, event) in in_log_order {
        let before = last.insert(
            event.partition_key.clone(),
            (sequence, event.causation_id.clone()),
        );
        assert!(before.is_none_or(|(_, id)| id < event.causation_id));
    }
}

/// The position was lost after the results were stored, as in a crash between the two.
#[tokio::test]
async fn events_that_are_read_again_are_stored_once() {
    let dir = tempdir().unwrap();
    let store = Arc::default();
    {
        let (broker, engine) = open(dir.path(), &store).await;
        stream(&broker, "in", 1);
        engine.create(pipe("p", "in", "out")).await.unwrap();
        engine.start();
        for i in 0..50 {
            broker.publish("default", "in", event(i)).await.unwrap();
        }
        wait_for_position(&broker, "in", "pipe:p").await;
    }
    let (broker, engine) = open(dir.path(), &store).await;
    broker
        .reset_cursor("default", "in", "pipe:p", 0, 10)
        .await
        .unwrap();
    engine.start();
    wait_for_position(&broker, "in", "pipe:p").await;
    wait_for(&broker, "out", 50).await;
}

#[tokio::test]
async fn a_pipe_reads_a_stream_that_is_created_later_from_its_start() {
    let dir = tempdir().unwrap();
    let (broker, engine) = open(dir.path(), &Arc::default()).await;
    engine.create(pipe("p", "in", "out")).await.unwrap();
    engine.start();
    stream(&broker, "in", 2);
    for i in 0..10 {
        broker.publish("default", "in", event(i)).await.unwrap();
    }
    wait_for(&broker, "out", 10).await;
}

#[tokio::test]
async fn an_event_that_the_target_refuses_goes_to_the_dead_letters() {
    let dir = tempdir().unwrap();
    let (broker, engine) = open(dir.path(), &Arc::default()).await;
    stream(&broker, "in", 1);
    stream(&broker, "out", 1);
    engine.start();
    engine.create(pipe("p", "in", "out")).await.unwrap();
    let taken = CloudEventEnvelope {
        id: "pipe:p:e0000".to_owned(),
        payload: Bytes::from_static(b"other"),
        ..Default::default()
    };
    broker.publish("default", "out", taken).await.unwrap();
    for i in 0..2 {
        broker.publish("default", "in", event(i)).await.unwrap();
    }
    wait_for(&broker, "out", 2).await;
    let dead = wait_for(&broker, "in.dlq", 1).await;
    let headers = &dead[0].event.as_ref().unwrap().headers;
    assert_eq!(headers["x-chaski-dlq-group"], "pipe:p");
    wait_for_position(&broker, "in", "pipe:p").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let rule = &engine.list(None)[0];
    assert_eq!((rule.forwarded_count, rule.progress.rejected_count), (1, 1));
}

/// A rule of an earlier version does not repeat the events that it forwarded then.
#[tokio::test]
async fn a_pipe_without_a_position_starts_with_new_events() {
    let dir = tempdir().unwrap();
    let store = Arc::new(Memory::default());
    let old = json!({ "p": {
        "id": "p", "namespace": "default", "source_stream": "in", "target_stream": "out",
        "filters": [], "add_headers": {}, "max_hops": 4, "enabled": true, "forwarded_count": 3,
    }});
    store.write("pipes", old.to_string().as_bytes()).unwrap();
    let (broker, engine) = open(dir.path(), &store).await;
    stream(&broker, "in", 1);
    broker.publish("default", "in", event(1)).await.unwrap();
    engine.start();
    wait_for_position(&broker, "in", "pipe:p").await;
    broker.publish("default", "in", event(2)).await.unwrap();
    let out = wait_for(&broker, "out", 1).await;
    assert_eq!(out[0].event.as_ref().unwrap().causation_id, "e0002");
}

#[tokio::test]
async fn a_deleted_pipe_stops() {
    let dir = tempdir().unwrap();
    let (broker, engine) = open(dir.path(), &Arc::default()).await;
    stream(&broker, "in", 1);
    engine.start();
    engine.create(pipe("p", "in", "out")).await.unwrap();
    broker.publish("default", "in", event(1)).await.unwrap();
    wait_for(&broker, "out", 1).await;
    assert!(engine.delete("p").await.unwrap());
    broker.publish("default", "in", event(2)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    wait_for(&broker, "out", 1).await;
    // One with the same name starts with new events again.
    engine.create(pipe("p", "in", "out")).await.unwrap();
    broker.publish("default", "in", event(3)).await.unwrap();
    let out = wait_for(&broker, "out", 2).await;
    let ids: Vec<_> = out
        .iter()
        .map(|d| &d.event.as_ref().unwrap().causation_id)
        .collect();
    assert_eq!(ids, ["e0001", "e0003"]);
}

/// The log files below `dir` that contain `text`.
fn files_with(dir: &Path, text: &str, found: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files_with(&path, text, found);
        } else if path.extension().is_none_or(|e| e != "redb") {
            let bytes = std::fs::read(&path).unwrap();
            if bytes.windows(text.len()).any(|w| w == text.as_bytes()) {
                found.push(path);
            }
        }
    }
}

#[tokio::test]
async fn a_damaged_partition_does_not_stop_the_others() {
    let dir = tempdir().unwrap();
    let (broker, engine) = open(dir.path(), &Arc::default()).await;
    stream(&broker, "in", 2);
    engine.create(pipe("p", "in", "out")).await.unwrap();
    let mut first = None;
    let mut good = 0;
    for n in 0..20 {
        let event = CloudEventEnvelope {
            id: format!("e{n}"),
            partition_key: format!("key-{n}"),
            payload: Bytes::from(format!("{{\"text\":\"payload-{n}-end\"}}")),
            ..CloudEventEnvelope::default()
        };
        let stored = broker.publish("default", "in", event).await.unwrap();
        if stored.partition == 0 {
            first.get_or_insert(n);
        } else {
            good += 1;
        }
    }
    assert!(good > 0);
    broker.flush().await.unwrap();
    let text = format!("payload-{}-end", first.unwrap());
    let mut files = Vec::new();
    files_with(dir.path(), &text, &mut files);
    assert_eq!(files.len(), 1);
    let bytes = std::fs::read(&files[0]).unwrap();
    let at = bytes.windows(text.len()).position(|w| w == text.as_bytes());
    let mut damaged = bytes;
    damaged[at.unwrap()] ^= 0xff;
    std::fs::write(&files[0], damaged).unwrap();

    engine.start();
    wait_for(&broker, "out", good).await;
    for _ in 0..500 {
        // It is noted at the end of the pass.
        if engine.list(None)[0].progress.last_error.is_some() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the damage was never reported");
}

/// Retention can remove a file between two that a pipe reads.
#[tokio::test]
async fn events_missing_in_the_middle_are_counted() {
    let dir = tempdir().unwrap();
    let store = Arc::default();
    {
        let (broker, engine) = open(dir.path(), &store).await;
        stream(&broker, "in", 1);
        engine.create(pipe("p", "in", "out")).await.unwrap();
        for n in 0..10 {
            let event = CloudEventEnvelope {
                id: format!("e{n}"),
                partition_key: format!("k{}", if n == 4 || n == 5 { 9 } else { n }),
                payload: Bytes::from_static(b"{}"),
                ..CloudEventEnvelope::default()
            };
            broker.publish("default", "in", event).await.unwrap();
        }
        // Leaves a hole like a removed file does: e9 replaces e4 and e5.
        let removed = broker.compact_stream("default", "in").await.unwrap();
        assert_eq!(removed.records_removed, 2);
    }
    let (broker, engine) = open(dir.path(), &store).await;
    engine.start();
    wait_for(&broker, "out", 8).await;
    wait_for_position(&broker, "in", "pipe:p").await;
    for _ in 0..500 {
        if engine.list(None)[0].progress.missed_count == 2 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("counted {}", engine.list(None)[0].progress.missed_count);
}
