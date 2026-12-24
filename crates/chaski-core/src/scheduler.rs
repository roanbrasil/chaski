//! Durable recurring event scheduler & cron workflow timers (`_sys.timers`).
//!
//! Enables autonomous agents and workflows to emit periodic `CloudEvents` (heartbeats,
//! orphan scans, reconciliation ticks, digests) into any target stream with deterministic
//! run IDs, missed-fire coalescing, `max_runs` caps, pause/resume controls, and full
//! audit logging on `_sys.timers`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use croner::Cron;
use croner::parser::{CronParser, Seconds, Year};
use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::broker::Broker;
use crate::durable::{Durable, Registry};
use crate::envelope::{normalize_namespace, now_ns};
use crate::error::{BrokerError, BrokerResult};

/// System audit stream where schedule lifecycle and firing events are persisted.
pub const TIMERS_AUDIT_STREAM: &str = "_sys.timers";

/// Minimum allowed interval (10 ms) to guard against tight spin loops while permitting fast tests.
pub const MIN_INTERVAL_MS: u64 = 10;

/// Request payload to create a recurring event schedule.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateScheduleRequest {
    /// Optional caller-supplied schedule ID; defaults to a `UUIDv7` when empty.
    #[serde(default)]
    pub id: Option<String>,
    /// Target namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Target stream to publish events into.
    pub stream: String,
    /// `CloudEvents` `type` attribute for emitted events.
    pub event_type: String,
    /// Optional partition key for emitted events.
    #[serde(default)]
    pub partition_key: String,
    /// JSON payload attached to every emitted event.
    #[serde(default = "default_payload")]
    pub payload: serde_json::Value,
    /// Fixed interval in milliseconds (takes precedence when > 0).
    #[serde(default)]
    pub interval_ms: u64,
    /// Optional expression: `"@every 5s"`, or five-field cron in UTC (`"0 9 * * MON"`, `"@hourly"`).
    #[serde(default)]
    pub cron: Option<String>,
    /// Optional maximum number of firings before auto-pausing.
    #[serde(default)]
    pub max_runs: Option<u64>,
    /// Start in paused state if `true`.
    #[serde(default)]
    pub paused: bool,
}

fn default_payload() -> serde_json::Value {
    serde_json::json!({})
}

/// Stored state of a recurring event schedule.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleRecord {
    /// Unique schedule identifier.
    pub id: String,
    /// Target namespace.
    pub namespace: String,
    /// Target stream.
    pub stream: String,
    /// Emitted event type.
    pub event_type: String,
    /// Partition key applied to emitted events.
    pub partition_key: String,
    /// JSON payload emitted on each firing.
    pub payload: serde_json::Value,
    /// Firing interval in milliseconds. For a cron expression, the distance between the two
    /// firings that follow the last change of this record.
    pub interval_ms: u64,
    /// Original cron/interval expression, if supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
    /// Optional cap on total firings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_runs: Option<u64>,
    /// Whether the schedule is currently paused (or completed via `max_runs`).
    pub paused: bool,
    /// Number of times this schedule has fired.
    pub run_count: u64,
    /// Creation timestamp in nanoseconds.
    pub created_at_ns: i64,
    /// Next scheduled firing timestamp in nanoseconds.
    pub next_fire_at_ns: i64,
    /// Timestamp of most recent firing in nanoseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_fired_at_ns: Option<i64>,
}

impl ScheduleRecord {
    // Explicit fields keep payloads, partition keys and future private inputs out of the audit log.
    fn audit_metadata(&self) -> serde_json::Value {
        serde_json::json!({
            "id": self.id, "namespace": self.namespace, "stream": self.stream,
            "event_type": self.event_type, "interval_ms": self.interval_ms,
            "cron": self.cron, "max_runs": self.max_runs, "paused": self.paused,
            "run_count": self.run_count, "created_at_ns": self.created_at_ns,
            "next_fire_at_ns": self.next_fire_at_ns, "last_fired_at_ns": self.last_fired_at_ns
        })
    }
}

/// Result of a single schedule firing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FireResult {
    /// Schedule ID that fired.
    pub schedule_id: String,
    /// Monotonic run number (1-based).
    pub run_number: u64,
    /// Emitted `CloudEvents` ID.
    pub event_id: String,
    /// Assigned log sequence on the target stream.
    pub sequence: u64,
}

/// When a schedule fires.
enum Cadence {
    /// A fixed distance after each firing.
    Every(u64),
    /// Calendar times in UTC.
    Calendar(Box<Cron>),
}

impl Cadence {
    /// Accepts `@every <N><ms|s|m|h>`, a five-field cron expression, or an alias such as
    /// `@hourly`, `@daily` or `@weekly`.
    fn parse(expr: &str) -> BrokerResult<Self> {
        let trimmed = expr.trim();
        if let Some(rest) = trimmed.strip_prefix("@every ") {
            return parse_every(rest.trim(), expr).map(Self::Every);
        }
        let pattern = if trimmed == "@minutely" {
            "* * * * *"
        } else {
            trimmed
        };
        CronParser::builder()
            .seconds(Seconds::Disallowed)
            .year(Year::Disallowed)
            .build()
            .parse(pattern)
            .map(|cron| Self::Calendar(Box::new(cron)))
            .map_err(|e| {
                BrokerError::InvalidArgument(format!(
                    "unsupported schedule expression '{expr}': {e} (expected @every <N><ms|s|m|h> or cron)"
                ))
            })
    }

    /// First firing after `now`.
    fn next_after(&self, now: i64) -> BrokerResult<i64> {
        match self {
            Self::Every(ms) => Ok(now.saturating_add(ms_to_ns(*ms))),
            Self::Calendar(cron) => Timestamp::from_nanosecond(i128::from(now))
                .ok()
                .map(|at| at.to_zoned_datetime(TimeZone::UTC))
                .and_then(|at| cron.find_next_occurrence(&at, false).ok())
                .and_then(|at| i64::try_from(at.timestamp().as_nanosecond()).ok())
                .ok_or_else(|| {
                    BrokerError::InvalidArgument("schedule expression never fires".to_owned())
                }),
        }
    }

    /// Distance between the next two firings, in milliseconds.
    fn interval_ms(&self, now: i64) -> BrokerResult<u64> {
        if let Self::Every(ms) = self {
            return Ok(*ms);
        }
        let first = self.next_after(now)?;
        let gap = self.next_after(first)?.saturating_sub(first);
        Ok(u64::try_from(gap / 1_000_000).unwrap_or(MIN_INTERVAL_MS))
    }
}

/// Parses a schedule expression and returns the distance between its next two firings in
/// milliseconds. For a cron expression the distance can change from one firing to the next.
///
/// Supported formats:
/// - `"@every <N>ms"`, `"@every <N>s"`, `"@every <N>m"`, `"@every <N>h"`
/// - Five-field cron in UTC, for example `"*/5 * * * *"` or `"0 9 * * MON"`
/// - `"@minutely"`, `"@hourly"`, `"@daily"`, `"@weekly"`, `"@monthly"`, `"@yearly"`
///
/// # Errors
/// Returns [`BrokerError::InvalidArgument`] if the expression cannot be parsed, never fires or is
/// below [`MIN_INTERVAL_MS`].
pub fn parse_schedule_expr(expr: &str) -> BrokerResult<u64> {
    Cadence::parse(expr)?.interval_ms(now_ns())
}

fn parse_every(token: &str, expr: &str) -> BrokerResult<u64> {
    let ms = if let Some(n) = token.strip_suffix("ms") {
        parse_pos_u64(n, expr)?
    } else if let Some(n) = token.strip_suffix('s') {
        parse_pos_u64(n, expr)?.saturating_mul(1_000)
    } else if let Some(n) = token.strip_suffix('m') {
        parse_pos_u64(n, expr)?.saturating_mul(60_000)
    } else if let Some(n) = token.strip_suffix('h') {
        parse_pos_u64(n, expr)?.saturating_mul(3_600_000)
    } else {
        return Err(BrokerError::InvalidArgument(format!(
            "unsupported @every unit in '{expr}' (use ms, s, m, or h)"
        )));
    };
    if ms < MIN_INTERVAL_MS {
        return Err(BrokerError::InvalidArgument(format!(
            "schedule interval {ms}ms is below minimum {MIN_INTERVAL_MS}ms"
        )));
    }
    Ok(ms)
}

fn parse_pos_u64(raw: &str, expr: &str) -> BrokerResult<u64> {
    let n = raw.trim().parse::<u64>().map_err(|_| {
        BrokerError::InvalidArgument(format!("invalid numeric value in schedule '{expr}'"))
    })?;
    if n == 0 {
        return Err(BrokerError::InvalidArgument(format!(
            "schedule interval must be > 0 in '{expr}'"
        )));
    }
    Ok(n)
}

fn ms_to_ns(ms: u64) -> i64 {
    i64::try_from(ms.saturating_mul(1_000_000)).unwrap_or(i64::MAX)
}

fn find<'a>(
    map: &'a mut HashMap<String, ScheduleRecord>,
    id: &str,
) -> BrokerResult<&'a mut ScheduleRecord> {
    map.get_mut(id)
        .ok_or_else(|| BrokerError::InvalidArgument(format!("schedule '{id}' not found")))
}

/// Sets the next firing after `now`. A saved expression that no longer parses keeps its interval.
fn plan_next(entry: &mut ScheduleRecord, now: i64) {
    let planned = entry.cron.as_deref().and_then(|expr| {
        let cadence = Cadence::parse(expr).ok()?;
        Some((
            cadence.next_after(now).ok()?,
            cadence.interval_ms(now).ok()?,
        ))
    });
    (entry.next_fire_at_ns, entry.interval_ms) = planned.unwrap_or_else(|| {
        let next = now.saturating_add(ms_to_ns(entry.interval_ms));
        (next, entry.interval_ms)
    });
}

/// Counts one firing. Missed intervals are coalesced instead of caught up in a burst.
fn advance(entry: &mut ScheduleRecord, now: i64) {
    entry.run_count = entry.run_count.saturating_add(1);
    entry.last_fired_at_ns = Some(now);
    plan_next(entry, now);
    if entry.max_runs.is_some_and(|max| entry.run_count >= max) {
        entry.paused = true;
    }
}

/// Durable recurring event scheduler publishing periodic `CloudEvents` into Chaski streams.
pub struct EventScheduler {
    broker: Arc<Broker>,
    schedules: Registry<ScheduleRecord>,
    /// Serializes firings, so two of them never share a run number.
    firing: Mutex<()>,
}

impl std::fmt::Debug for EventScheduler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventScheduler").finish_non_exhaustive()
    }
}

impl EventScheduler {
    /// Creates a new [`EventScheduler`] bound to `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            schedules: Registry::default(),
            firing: Mutex::new(()),
        }
    }

    /// Restores the schedules saved in `durable` and keeps it up to date.
    ///
    /// A run is counted only after its event is stored. Run numbers form the event IDs, so a crash
    /// in between publishes the same ID again and the broker drops the duplicate.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if saved schedules cannot be read.
    pub fn with_durable(mut self, durable: Durable) -> BrokerResult<Self> {
        self.schedules = Registry::open(durable)?;
        Ok(self)
    }

    /// Registers a new recurring schedule and records a `chaski.timer.created` audit event
    /// on `_sys.timers`.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] on invalid `stream/event_type/interval`.
    pub async fn create(&self, req: CreateScheduleRequest) -> BrokerResult<ScheduleRecord> {
        if req.stream.trim().is_empty() {
            return Err(BrokerError::InvalidArgument(
                "schedule stream must not be empty".to_owned(),
            ));
        }
        if req.event_type.trim().is_empty() {
            return Err(BrokerError::InvalidArgument(
                "schedule event_type must not be empty".to_owned(),
            ));
        }

        // An explicit interval wins, so the record does not keep an expression it ignores.
        let now = now_ns();
        let (cron, interval_ms) = if req.interval_ms > 0 {
            if req.interval_ms < MIN_INTERVAL_MS {
                return Err(BrokerError::InvalidArgument(format!(
                    "interval_ms {} is below minimum {MIN_INTERVAL_MS}ms",
                    req.interval_ms
                )));
            }
            (None, req.interval_ms)
        } else if let Some(expr) = req.cron {
            let interval_ms = Cadence::parse(&expr)?.interval_ms(now)?;
            (Some(expr), interval_ms)
        } else {
            return Err(BrokerError::InvalidArgument(
                "either interval_ms or cron expression must be provided".to_owned(),
            ));
        };

        let id = req
            .id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("sched-{}", Uuid::now_v7()));
        let namespace = normalize_namespace(&req.namespace);

        let mut rec = ScheduleRecord {
            id: id.clone(),
            namespace: namespace.clone(),
            stream: req.stream,
            event_type: req.event_type,
            partition_key: req.partition_key,
            payload: req.payload,
            interval_ms,
            cron,
            max_runs: req.max_runs,
            paused: req.paused,
            run_count: 0,
            created_at_ns: now,
            next_fire_at_ns: now,
            last_fired_at_ns: None,
        };
        plan_next(&mut rec, now);

        self.schedules
            .change(|map| {
                map.insert(id, rec.clone());
                Ok(())
            })
            .await?;
        self.emit_timer_audit(&namespace, "chaski.timer.created", &rec.audit_metadata())
            .await;
        Ok(rec)
    }

    /// Lists all registered schedules, optionally filtered by `namespace`.
    pub fn list(&self, namespace: Option<&str>) -> Vec<ScheduleRecord> {
        let mut out = self.select(|s| namespace.is_none_or(|ns| s.namespace == ns));
        out.sort_by_key(|a| a.created_at_ns);
        out
    }

    /// Returns a single schedule by ID, if present.
    pub fn get(&self, id: &str) -> Option<ScheduleRecord> {
        self.schedules.get(id)
    }

    fn select(&self, keep: impl Fn(&ScheduleRecord) -> bool) -> Vec<ScheduleRecord> {
        self.schedules
            .read(|map| map.values().filter(|s| keep(s)).cloned().collect())
    }

    /// Pauses an existing schedule.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if the schedule does not exist.
    pub async fn pause(&self, id: &str) -> BrokerResult<ScheduleRecord> {
        let rec = self
            .schedules
            .change(|map| {
                let entry = find(map, id)?;
                entry.paused = true;
                Ok(entry.clone())
            })
            .await?;
        self.emit_timer_audit(&rec.namespace, "chaski.timer.paused", &rec.audit_metadata())
            .await;
        Ok(rec)
    }

    /// Resumes a paused schedule and resets `next_fire_at_ns` relative to now (coalescing missed fires).
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if the schedule does not exist.
    pub async fn resume(&self, id: &str) -> BrokerResult<ScheduleRecord> {
        let rec = self
            .schedules
            .change(|map| {
                let entry = find(map, id)?;
                entry.paused = false;
                plan_next(entry, now_ns());
                Ok(entry.clone())
            })
            .await?;
        self.emit_timer_audit(
            &rec.namespace,
            "chaski.timer.resumed",
            &rec.audit_metadata(),
        )
        .await;
        Ok(rec)
    }

    /// Deletes a schedule by ID. Returns `false` if it does not exist.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if the deletion cannot be saved.
    pub async fn delete(&self, id: &str) -> BrokerResult<bool> {
        let removed = self.schedules.change(|map| Ok(map.remove(id))).await?;
        if let Some(rec) = removed {
            self.emit_timer_audit(
                &rec.namespace,
                "chaski.timer.deleted",
                &rec.audit_metadata(),
            )
            .await;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Manually triggers a single immediate firing of schedule `id` (even if paused).
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if not found, or any publish error.
    pub async fn trigger_now(&self, id: &str) -> BrokerResult<FireResult> {
        let _firing = self.firing.lock().await;
        let rec = self
            .get(id)
            .ok_or_else(|| BrokerError::InvalidArgument(format!("schedule '{id}' not found")))?;
        self.fire(&rec, now_ns()).await
    }

    /// Evaluates all schedules at `current_ns` and fires every due, non-paused schedule once
    /// (coalescing any missed intervals). A schedule that cannot fire stays due.
    pub async fn tick_once(&self, current_ns: i64) -> Vec<FireResult> {
        // A clustered follower cannot publish. Keep the state for the leader.
        if !self.broker.accepts_writes() {
            return Vec::new();
        }
        let _firing = self.firing.lock().await;
        let due = self.select(|entry| !entry.paused && entry.next_fire_at_ns <= current_ns);

        let mut results = Vec::with_capacity(due.len());
        for rec in due {
            match self.fire(&rec, current_ns).await {
                Ok(fired) => results.push(fired),
                Err(err) => {
                    tracing::error!(schedule = %rec.id, error = %err, "schedule not fired, will retry");
                }
            }
        }
        results
    }

    /// Publishes the next run of `rec`, then counts it.
    async fn fire(&self, rec: &ScheduleRecord, now: i64) -> BrokerResult<FireResult> {
        let result = self
            .publish_fire(rec, rec.run_count.saturating_add(1), now)
            .await?;
        self.schedules
            .change(|map| {
                // The schedule may have been deleted or replaced while the event was being stored, or
                // an earlier leader already counted this run.
                if let Some(entry) = map.get_mut(&rec.id).filter(|entry| {
                    (entry.created_at_ns, entry.run_count) == (rec.created_at_ns, rec.run_count)
                }) {
                    advance(entry, now);
                }
                Ok(())
            })
            .await?;
        self.emit_timer_audit(&rec.namespace, "chaski.timer.fired", &result)
            .await;
        Ok(result)
    }

    /// Spawns a background tokio task that ticks the scheduler every `tick_interval`.
    #[must_use]
    pub fn spawn_background_loop(
        self: Arc<Self>,
        tick_interval: Duration,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(tick_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let _ = self.tick_once(now_ns()).await;
            }
        })
    }

    async fn publish_fire(
        &self,
        rec: &ScheduleRecord,
        run_number: u64,
        fired_at_ns: i64,
    ) -> BrokerResult<FireResult> {
        // Ensure target stream exists (schemaless auto-create only if absent)
        if self
            .broker
            .get_stream(&rec.namespace, &rec.stream)
            .await
            .is_err()
        {
            let mut cfg = StreamConfig::new(&rec.namespace, &rec.stream);
            cfg.schemaless = true;
            let _ = self.broker.create_stream(cfg);
        }

        // The creation time keeps a recreated schedule from reusing the IDs of the deleted one,
        // whose events the broker would take for duplicates.
        let event_id = format!("{}-{}-run-{run_number}", rec.id, rec.created_at_ns);
        let payload_bytes = serde_json::to_vec(&rec.payload).unwrap_or_default();
        let env = CloudEventEnvelope {
            id: event_id.clone(),
            source: "chaski://scheduler".to_owned(),
            event_type: rec.event_type.clone(),
            datacontenttype: "application/json".to_owned(),
            partition_key: rec.partition_key.clone(),
            correlation_id: rec.id.clone(),
            causation_id: format!("timer:{}:{run_number}", rec.id),
            sender: "system:scheduler".to_owned(),
            time_ns: fired_at_ns,
            payload: Bytes::from(payload_bytes),
            ..Default::default()
        };

        let outcome = self
            .broker
            .publish(&rec.namespace, &rec.stream, env)
            .await?;

        Ok(FireResult {
            schedule_id: rec.id.clone(),
            run_number,
            event_id,
            sequence: outcome.sequence,
        })
    }

    async fn emit_timer_audit<T: Serialize>(&self, namespace: &str, event_type: &str, body: &T) {
        if self
            .broker
            .get_stream(namespace, TIMERS_AUDIT_STREAM)
            .await
            .is_err()
        {
            let mut cfg = StreamConfig::new(namespace, TIMERS_AUDIT_STREAM);
            cfg.schemaless = true;
            let _ = self.broker.create_stream(cfg);
        }
        if let Ok(bytes) = serde_json::to_vec(body) {
            let env = CloudEventEnvelope {
                id: Uuid::now_v7().to_string(),
                source: "chaski://scheduler".to_owned(),
                event_type: event_type.to_owned(),
                datacontenttype: "application/json".to_owned(),
                sender: "system:scheduler".to_owned(),
                time_ns: now_ns(),
                payload: Bytes::from(bytes),
                ..Default::default()
            };
            let _ = self
                .broker
                .publish(namespace, TIMERS_AUDIT_STREAM, env)
                .await;
        }
    }
}
