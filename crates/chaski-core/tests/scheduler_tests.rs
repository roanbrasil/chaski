//! Unit & integration tests for the recurring `EventScheduler` and `_sys.timers` audit log.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use chaski_core::{
    Broker, CreateScheduleRequest, Durable, EventScheduler, RegistryStore, TIMERS_AUDIT_STREAM,
    now_ns, parse_schedule_expr,
};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde_json::json;
use tempfile::tempdir;

#[test]
fn schedule_expression_parser_supports_every_aliases_and_cron() {
    assert_eq!(parse_schedule_expr("@every 50ms").unwrap(), 50);
    assert_eq!(parse_schedule_expr("@every 5s").unwrap(), 5_000);
    assert_eq!(parse_schedule_expr("@every 2m").unwrap(), 120_000);
    assert_eq!(parse_schedule_expr("@every 1h").unwrap(), 3_600_000);
    assert_eq!(parse_schedule_expr("@minutely").unwrap(), 60_000);
    assert_eq!(parse_schedule_expr("@hourly").unwrap(), 3_600_000);
    assert_eq!(parse_schedule_expr("@daily").unwrap(), 86_400_000);
    assert_eq!(parse_schedule_expr("* * * * *").unwrap(), 60_000);
    assert_eq!(parse_schedule_expr("*/5 * * * *").unwrap(), 300_000);
    assert_eq!(parse_schedule_expr("0 */2 * * *").unwrap(), 7_200_000);

    assert!(parse_schedule_expr("@every 1ms").is_err());
    assert!(parse_schedule_expr("@every 0s").is_err());
    assert!(parse_schedule_expr("invalid cron").is_err());
}

#[tokio::test]
async fn recurring_scheduler_fires_coalesces_caps_max_runs_and_audits_timers() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let scheduler = Arc::new(EventScheduler::new(Arc::clone(&broker)));

    let sched = scheduler
        .create(CreateScheduleRequest {
            id: Some("orphan-scan".to_owned()),
            namespace: "default".to_owned(),
            stream: "ops.ticks".to_owned(),
            event_type: "ops.orphan_scan.tick".to_owned(),
            partition_key: "ops".to_owned(),
            payload: json!({"check": "orphans"}),
            interval_ms: 0,
            cron: Some("@every 100ms".to_owned()),
            max_runs: Some(2),
            paused: false,
        })
        .await
        .unwrap();
    assert_eq!(sched.interval_ms, 100);
    assert_eq!(sched.run_count, 0);

    // Not due yet at created_at_ns
    assert!(scheduler.tick_once(sched.created_at_ns).await.is_empty());

    // Simulate a long sleep (10 seconds later) -> missed-fire coalescing emits ONLY 1 event!
    let t1 = sched.created_at_ns + 10_000_000_000;
    let fired1 = scheduler.tick_once(t1).await;
    assert_eq!(fired1.len(), 1);
    assert_eq!(fired1[0].run_number, 1);
    let run_id = |n: u64| format!("orphan-scan-{}-run-{n}", sched.created_at_ns);
    assert_eq!(fired1[0].event_id, run_id(1));

    // Second firing hits max_runs=2 and auto-pauses
    let t2 = t1 + 200_000_000;
    let fired2 = scheduler.tick_once(t2).await;
    assert_eq!(fired2.len(), 1);
    assert_eq!(fired2[0].run_number, 2);
    assert!(scheduler.get("orphan-scan").unwrap().paused);

    // Third tick does nothing because auto-paused
    let t3 = t2 + 500_000_000;
    assert!(scheduler.tick_once(t3).await.is_empty());

    // Target stream has exactly 2 events with deterministic IDs & causation_id
    let events = broker
        .read_events("default", "ops.ticks", 1, 10)
        .await
        .unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].event.as_ref().unwrap().id, run_id(1));
    assert_eq!(events[1].event.as_ref().unwrap().id, run_id(2));

    // Pause/resume/manual trigger & delete lifecycle
    let resumed = scheduler.resume("orphan-scan").await.unwrap();
    assert!(!resumed.paused);
    let manual = scheduler.trigger_now("orphan-scan").await.unwrap();
    assert_eq!(manual.run_number, 3);
    assert!(scheduler.delete("orphan-scan").await.unwrap());
    assert!(scheduler.get("orphan-scan").is_none());

    // `_sys.timers` audit stream recorded created, fired x3, resumed, deleted
    let audits = broker
        .read_events("default", TIMERS_AUDIT_STREAM, 1, 20)
        .await
        .unwrap();
    assert!(
        audits.len() >= 5,
        "expected timer lifecycle audits, got {}",
        audits.len()
    );
    for audit in audits {
        let data: serde_json::Value =
            serde_json::from_slice(&audit.event.unwrap().payload).unwrap();
        assert!(data.get("payload").is_none());
        assert!(data.get("partition_key").is_none());
        assert!(data.get("id").or_else(|| data.get("schedule_id")).is_some());
    }
    let _ = now_ns();
}

/// In-memory store that can be told to fail, standing in for a full or broken disk.
#[derive(Debug, Default)]
struct FlakyStore {
    broken: AtomicBool,
    saved: Mutex<HashMap<String, Vec<u8>>>,
}

impl RegistryStore for FlakyStore {
    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(self.saved.lock().unwrap().get(key).cloned())
    }

    fn write(&self, key: &str, value: &[u8]) -> Result<(), String> {
        if self.broken.load(Ordering::SeqCst) {
            return Err("injected storage failure".to_owned());
        }
        self.saved
            .lock()
            .unwrap()
            .insert(key.to_owned(), value.to_vec());
        Ok(())
    }
}

#[tokio::test]
async fn a_run_that_was_published_but_not_counted_is_retried_without_a_duplicate() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let store = Arc::new(FlakyStore::default());
    let start = || {
        EventScheduler::new(Arc::clone(&broker))
            .with_durable(Durable::new(store.clone(), "schedules"))
            .unwrap()
    };
    let scheduler = start();
    let request = |id: &str| {
        serde_json::from_value(json!({
            "id": id, "stream": "ticks", "event_type": "tick", "interval_ms": 100, "max_runs": 1
        }))
        .unwrap()
    };
    let created = scheduler.create(request("last-run")).await.unwrap();

    store.broken.store(true, Ordering::SeqCst);
    assert!(scheduler.create(request("other")).await.is_err());
    assert!(scheduler.get("other").is_none());
    assert!(scheduler.pause("last-run").await.is_err());
    assert!(scheduler.delete("last-run").await.is_err());
    // The event is stored, but the process "dies" before counting the run.
    assert!(
        scheduler
            .tick_once(created.next_fire_at_ns)
            .await
            .is_empty()
    );
    drop(scheduler);
    store.broken.store(false, Ordering::SeqCst);

    let scheduler = start();
    assert_eq!(scheduler.get("last-run").unwrap().run_count, 0);
    let fired = scheduler.tick_once(created.next_fire_at_ns + 1).await;
    assert_eq!(fired.len(), 1);
    assert_eq!(
        fired[0].event_id,
        format!("last-run-{}-run-1", created.created_at_ns)
    );
    assert!(scheduler.get("last-run").unwrap().paused);
    let events = broker.read_events("default", "ticks", 1, 10).await.unwrap();
    assert_eq!(events.len(), 1);
}

#[tokio::test]
async fn a_run_that_could_not_be_published_stays_due() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let scheduler = EventScheduler::new(Arc::clone(&broker));
    let request = || {
        serde_json::from_value(json!({
            "id": "s", "stream": "ticks", "event_type": "tick", "interval_ms": 100, "max_runs": 1
        }))
        .unwrap()
    };
    let created = scheduler.create(request()).await.unwrap();
    let mut stream = StreamConfig::new("default", "ticks");
    stream.schemaless = true;
    broker.create_stream(stream).unwrap();
    // The run ID is taken by an event with another payload, so the broker refuses the run.
    broker
        .publish(
            "default",
            "ticks",
            CloudEventEnvelope {
                id: format!("s-{}-run-1", created.created_at_ns),
                payload: "other".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        scheduler
            .tick_once(created.next_fire_at_ns)
            .await
            .is_empty()
    );
    let kept = scheduler.get("s").unwrap();
    assert_eq!((kept.run_count, kept.paused), (0, false));

    // A schedule recreated under the same ID does not inherit the conflict.
    assert!(scheduler.delete("s").await.unwrap());
    let recreated = scheduler.create(request()).await.unwrap();
    let fired = scheduler.tick_once(recreated.next_fire_at_ns).await;
    assert_eq!(fired.len(), 1);
}

fn at(text: &str) -> i64 {
    let at: jiff::Timestamp = text.parse().unwrap();
    i64::try_from(at.as_nanosecond()).unwrap()
}

/// Fires a schedule at `now` and returns when it fires next.
async fn next_after(expr: &str, now: &str) -> i64 {
    let dir = tempdir().unwrap();
    let scheduler = EventScheduler::new(Broker::open(dir.path()).unwrap());
    let req = serde_json::json!({
        "id": "s", "stream": "ticks", "event_type": "tick", "cron": expr
    });
    let created = scheduler
        .create(serde_json::from_value(req).unwrap())
        .await
        .unwrap();
    assert!(created.next_fire_at_ns > created.created_at_ns);
    // Far enough ahead that every expression below is due.
    assert_eq!(scheduler.tick_once(at(now)).await.len(), 1);
    scheduler.get("s").unwrap().next_fire_at_ns
}

#[tokio::test]
async fn cron_expressions_fire_at_calendar_times_in_utc() {
    // 2040-01-03 is a Tuesday.
    let now = "2040-01-03T10:02:30Z";
    for (expr, expected) in [
        ("0 9 * * MON", "2040-01-09T09:00:00Z"),
        ("*/5 * * * *", "2040-01-03T10:05:00Z"),
        ("30 8 1 * *", "2040-02-01T08:30:00Z"),
        ("0 9-17 * * 1-5", "2040-01-03T11:00:00Z"),
        ("0 0 29 2 *", "2040-02-29T00:00:00Z"),
        ("@hourly", "2040-01-03T11:00:00Z"),
        ("@daily", "2040-01-04T00:00:00Z"),
        ("@every 5m", "2040-01-03T10:07:30Z"),
    ] {
        assert_eq!(next_after(expr, now).await, at(expected), "{expr}");
    }
}

#[tokio::test]
async fn rejects_expressions_that_never_fire_and_prefers_an_explicit_interval() {
    for expr in ["0 0 30 2 *", "61 * * * *", "* * * * * *", "", "@every 5"] {
        assert!(parse_schedule_expr(expr).is_err(), "{expr}");
    }
    let dir = tempdir().unwrap();
    let scheduler = EventScheduler::new(Broker::open(dir.path()).unwrap());
    let req = serde_json::json!({
        "stream": "ticks", "event_type": "tick", "interval_ms": 250, "cron": "0 9 * * MON"
    });
    let created = scheduler
        .create(serde_json::from_value(req).unwrap())
        .await
        .unwrap();
    assert_eq!((created.interval_ms, created.cron), (250, None));
}
