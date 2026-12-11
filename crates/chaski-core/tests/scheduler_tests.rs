//! Unit & integration tests for the recurring `EventScheduler` and `_sys.timers` audit log.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use chaski_core::{
    Broker, CreateScheduleRequest, EventScheduler, TIMERS_AUDIT_STREAM, now_ns, parse_schedule_expr,
};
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
    assert_eq!(fired1[0].event_id, "orphan-scan-run-1");

    // Second firing hits max_runs=2 and auto-pauses
    let t2 = t1 + 200_000_000;
    let fired2 = scheduler.tick_once(t2).await;
    assert_eq!(fired2.len(), 1);
    assert_eq!(fired2[0].run_number, 2);
    assert!(scheduler.get("orphan-scan").await.unwrap().paused);

    // Third tick does nothing because auto-paused
    let t3 = t2 + 500_000_000;
    assert!(scheduler.tick_once(t3).await.is_empty());

    // Target stream has exactly 2 events with deterministic IDs & causation_id
    let events = broker
        .read_events("default", "ops.ticks", 1, 10)
        .await
        .unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].event.as_ref().unwrap().id, "orphan-scan-run-1");
    assert_eq!(events[1].event.as_ref().unwrap().id, "orphan-scan-run-2");

    // Pause/resume/manual trigger & delete lifecycle
    let resumed = scheduler.resume("orphan-scan").await.unwrap();
    assert!(!resumed.paused);
    let manual = scheduler.trigger_now("orphan-scan").await.unwrap();
    assert_eq!(manual.run_number, 3);
    assert!(scheduler.delete("orphan-scan").await);
    assert!(scheduler.get("orphan-scan").await.is_none());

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
    let _ = now_ns();
}
