//! Reads of streams with more events than one page of [`Broker::read_events`] holds.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chaski_core::{
    Broker, EvalCompareRequest, ExecutionJournal, Positions, StreamQuery, build_causation_graph,
    inspect_dlq, list_eval_history, query_stream, redrive_dlq, replay_stream, run_eval_compare,
};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde_json::json;
use tempfile::{TempDir, tempdir};

const EVENTS: u32 = 1_200;

fn open(streams: &[(&str, u32)]) -> (TempDir, Arc<Broker>) {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    for (name, partitions) in streams {
        let mut cfg = StreamConfig::new("default", *name);
        cfg.schemaless = true;
        cfg.partitions = *partitions;
        broker.create_stream(cfg).unwrap();
    }
    (dir, broker)
}

/// The event times run backwards, so time order and log order disagree.
fn event(i: u32) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id: format!("e{i}"),
        source: "test".to_owned(),
        event_type: if i < 600 { "early" } else { "late" }.to_owned(),
        partition_key: format!("k{}", i % 50),
        correlation_id: format!("c{i}"),
        time_ns: 2_000_000_000_000_000_000 - i64::from(i),
        payload: json!({ "i": i }).to_string().into(),
        ..Default::default()
    }
}

async fn publish(broker: &Broker, stream: &str, events: impl Iterator<Item = CloudEventEnvelope>) {
    for e in events {
        broker.publish("default", stream, e).await.unwrap();
    }
}

#[tokio::test]
async fn a_scan_returns_every_event_in_log_order_and_ends() {
    let (_dir, broker) = open(&[("s", 4)]);
    publish(&broker, "s", (0..EVENTS).map(event)).await;

    let mut scan = broker.scan_events("default", "s", |_| 1).await.unwrap();
    // Events stored after the start do not belong to the scan.
    publish(&broker, "s", (EVENTS..EVENTS + 100).map(event)).await;

    let mut last: BTreeMap<u32, u64> = BTreeMap::new();
    let mut ids = BTreeSet::new();
    assert!(!scan.is_done());
    while let Some(page) = scan.next_page(&broker, usize::MAX).await.unwrap() {
        for d in page {
            assert!(last.insert(d.partition, d.sequence).unwrap_or(0) < d.sequence);
            assert!(ids.insert(d.event.unwrap().id));
        }
    }
    assert!(scan.is_done());
    assert_eq!(last.len(), 4);
    assert_eq!(ids.len(), EVENTS as usize);
    assert!((0..EVENTS).all(|i| ids.contains(&format!("e{i}"))));
}

#[tokio::test]
async fn a_scan_passes_pages_of_expired_events() {
    let (_dir, broker) = open(&[("s", 1)]);
    let expired = (0..1_100).map(|i| CloudEventEnvelope {
        ttl_ms: 1,
        time_ns: 1,
        ..event(i)
    });
    publish(&broker, "s", expired).await;
    publish(&broker, "s", std::iter::once(event(1_100))).await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    let all = broker.read_all_events("default", "s", 10).await.unwrap();
    assert!(all.complete);
    assert_eq!(all.events.len(), 1);
    assert_eq!(all.events[0].sequence, 1_101);
}

/// Reads on from page to page and checks each one. Returns the events of each partition.
async fn read_pages(broker: &Broker, stream: &str, limit: usize) -> BTreeMap<u32, BTreeSet<u64>> {
    let mut seen: BTreeMap<u32, BTreeSet<u64>> = BTreeMap::new();
    let mut at = Positions::new();
    loop {
        let from = |p| at.get(&p).copied().unwrap_or(1);
        let page = broker.read_event_page("default", stream, from, limit);
        let page = page.await.unwrap();
        assert!(page.events.len() <= limit);
        for d in &page.events {
            let seen = seen.entry(d.partition).or_default();
            let in_order = seen.last().is_none_or(|last| *last < d.sequence);
            assert!(in_order, "{}:{}", d.partition, d.sequence);
            seen.insert(d.sequence);
        }
        at = page.next;
        if !page.has_more {
            return seen;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pages_return_every_event_once_in_log_order() {
    let (_dir, broker) = open(&[("back", 4), ("one", 1), ("busy", 4), ("busy-one", 1)]);
    publish(&broker, "back", (0..EVENTS).map(event)).await;
    publish(&broker, "one", (0..EVENTS).map(event)).await;
    let mut writers = Vec::new();
    for w in 0..16 {
        let broker = Arc::clone(&broker);
        writers.push(tokio::spawn(async move {
            for stream in ["busy", "busy-one"] {
                let now = |i| CloudEventEnvelope {
                    time_ns: 0,
                    ..event(i)
                };
                let mine = (0..EVENTS).filter(|i| i % 16 == w).map(now);
                publish(&broker, stream, mine).await;
            }
        }));
    }
    for writer in writers {
        writer.await.unwrap();
    }
    for (stream, partitions) in [("back", 4), ("one", 1), ("busy", 4), ("busy-one", 1)] {
        for limit in [7, 100, 500] {
            let seen = read_pages(&broker, stream, limit).await;
            assert_eq!(seen.len(), partitions, "{stream}");
            let total: usize = seen.values().map(BTreeSet::len).sum();
            assert_eq!(total, EVENTS as usize, "{stream} by {limit}");
        }
    }
}

#[tokio::test]
async fn a_page_mixes_partitions_by_time() {
    let (_dir, broker) = open(&[("s", 4)]);
    let forward = (0..100).map(|i| CloudEventEnvelope {
        time_ns: 1_000_000_000_000_000_000 + i64::from(i),
        ..event(i)
    });
    publish(&broker, "s", forward).await;
    let page = broker.read_event_page("default", "s", |_| 1, 100);
    let ids = page.await.unwrap().events.into_iter();
    let ids: Vec<String> = ids.map(|d| d.event.unwrap().id).collect();
    assert_eq!(ids, (0..100).map(|i| format!("e{i}")).collect::<Vec<_>>());
}

#[tokio::test]
async fn pages_go_past_expired_events_and_on_to_new_ones() {
    let (_dir, broker) = open(&[("s", 1)]);
    let expired = (0..150).map(|i| CloudEventEnvelope {
        ttl_ms: 1,
        time_ns: 1,
        ..event(i)
    });
    publish(&broker, "s", expired).await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    let page = broker.read_event_page("default", "s", |_| 1, 100);
    let page = page.await.unwrap();
    assert!(page.events.is_empty() && page.has_more);
    assert_eq!(page.next[&0], 101);
    let page = broker.read_event_page("default", "s", |p| page.next[&p], 100);
    let page = page.await.unwrap();
    assert!(page.events.is_empty() && !page.has_more);

    publish(&broker, "s", std::iter::once(event(150))).await;
    let page = broker.read_event_page("default", "s", |p| page.next[&p], 100);
    let page = page.await.unwrap();
    assert_eq!((page.events.len(), page.has_more), (1, false));
    assert_eq!(page.next[&0], 152);
}

#[tokio::test]
async fn a_query_covers_the_stream_or_says_that_it_did_not() {
    let (_dir, broker) = open(&[("s", 4)]);
    publish(&broker, "s", (0..EVENTS).map(event)).await;
    let mut query = StreamQuery {
        event_type: Some("late".to_owned()),
        group_by: Some("event_type".to_owned()),
        limit: 3,
        ..Default::default()
    };

    let all = query_stream(&broker, "default", "s", &query).await.unwrap();
    assert!(all.complete);
    assert_eq!((all.scanned, all.matched), (1_200, 600));
    assert_eq!(all.groups.unwrap()["late"], 600);
    // The earliest by event time come first, wherever they are stored.
    let ids: Vec<&str> = all.events.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, ["e1199", "e1198", "e1197"]);

    query.scan_limit = 700;
    let part = query_stream(&broker, "default", "s", &query).await.unwrap();
    assert!(!part.complete);
    assert_eq!(part.scanned, 700);
}

#[tokio::test]
async fn a_journal_finds_its_steps_past_one_page() {
    let (_dir, broker) = open(&[("_sys.journal.t", 1)]);
    let journal = ExecutionJournal::new(Arc::clone(&broker));
    let steps = (0..700).map(|i| CloudEventEnvelope {
        payload: json!({
            "task_id": "t", "step_key": format!("s{i}"), "input_event_id": format!("in{i}"),
            "kind": "tool", "result": i, "timestamp_ns": i,
        })
        .to_string()
        .into(),
        ..event(i)
    });
    publish(&broker, "_sys.journal.t", steps).await;

    assert_eq!(journal.list_steps("t").await.unwrap().len(), 700);
    for i in [0, 699] {
        let step = journal.get_step("t", &format!("s{i}")).await.unwrap();
        assert_eq!(step.unwrap().result, json!(i));
    }
    // A step that is already there keeps its first result.
    let again = journal.record_step("t", "s0", "", "tool", json!("new"));
    assert_eq!(again.await.unwrap().result, json!(0));
}

#[tokio::test]
async fn dead_letters_are_found_past_one_page() {
    let (_dir, broker) = open(&[("s", 1), ("s.dlq", 1)]);
    let dead = (0..700).map(|i| {
        let mut e = event(i);
        let group = if i < 600 { "a" } else { "b" };
        e.headers
            .insert("x-chaski-dlq-group".to_owned(), group.to_owned());
        e
    });
    publish(&broker, "s.dlq", dead).await;

    let of_b = inspect_dlq(&broker, "default", "s", Some("b"), 500);
    assert_eq!(of_b.await.unwrap().len(), 100);
    let last = redrive_dlq(&broker, "default", "s", None, &[700], 10);
    assert_eq!(last.await.unwrap().redriven_count, 1);
    let none = inspect_dlq(&broker, "default", "other", None, 10);
    assert!(none.await.unwrap().is_empty());
}

#[tokio::test]
async fn an_evaluation_sees_drift_past_one_page() {
    let (_dir, broker) = open(&[("base", 4), ("next", 1)]);
    publish(&broker, "base", (0..EVENTS).map(event)).await;
    let changed = (0..EVENTS).map(|i| {
        let mut e = event(i);
        // Time order reads from the last event, log order from the first. Drift sits in between.
        if i == 600 {
            e.payload = json!({ "i": "changed" }).to_string().into();
        }
        e
    });
    publish(&broker, "next", changed).await;

    let request: EvalCompareRequest = serde_json::from_value(json!({
        "baseline_stream": "base", "candidate_stream": "next", "limit": 50_000,
    }))
    .unwrap();
    let report = serde_json::to_value(run_eval_compare(&broker, &request).await.unwrap()).unwrap();
    assert!(report.to_string().contains("\"c600\""), "{report}");
    assert_eq!(
        list_eval_history(&broker, "default", 1)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn a_replayed_stream_passes_its_evaluation() {
    let (_dir, broker) = open(&[("base", 4), ("part", 1), ("copy", 1)]);
    publish(&broker, "base", (0..EVENTS).map(event)).await;
    let part = replay_stream(&broker, "default", "base", "part", 1, 700);
    let part = part.await.unwrap();
    assert_eq!((part.replayed, part.complete), (700, false));
    let copy = replay_stream(&broker, "default", "base", "copy", 1, 50_000);
    let copy = copy.await.unwrap();
    assert_eq!((copy.replayed, copy.complete), (EVENTS as usize, true));

    let mut request: EvalCompareRequest = serde_json::from_value(json!({
        "baseline_stream": "base", "candidate_stream": "copy",
    }))
    .unwrap();
    let report = run_eval_compare(&broker, &request).await.unwrap();
    assert_eq!(report.matched_cases, EVENTS as usize);
    assert!(report.gate_passed && report.complete);

    // The two streams keep different cases when the limit cuts them. The report says so.
    request.limit = 700;
    assert!(!run_eval_compare(&broker, &request).await.unwrap().complete);
}

#[tokio::test]
async fn a_causation_graph_finds_a_task_past_one_page() {
    let (_dir, broker) = open(&[("s", 1)]);
    let events = (0..EVENTS).map(|i| CloudEventEnvelope {
        task_id: if i < 1_100 { "old" } else { "new" }.to_owned(),
        ..event(i)
    });
    publish(&broker, "s", events).await;

    let graph = build_causation_graph(&broker, "default", Some("new"), None, 200);
    let graph = graph.await.unwrap();
    assert_eq!((graph.nodes.len(), graph.complete), (100, true));
    let graph = build_causation_graph(&broker, "default", Some("old"), None, 200);
    let graph = graph.await.unwrap();
    assert_eq!((graph.nodes.len(), graph.complete), (200, false));
}
