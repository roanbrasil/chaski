//! Durable recurring event scheduler & cron workflow timers (`_sys.timers`).
//!
//! Enables autonomous agents and workflows to emit periodic `CloudEvents` (heartbeats,
//! orphan scans, reconciliation ticks, digests) into any target stream with deterministic
//! run IDs, missed-fire coalescing, `max_runs` caps, pause/resume controls, and full
//! audit logging on `_sys.timers`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::broker::Broker;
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
    /// Optional human/cron expression (e.g. `"@every 5s"`, `"@hourly"`, `"*/5 * * * *"`).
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
    /// Effective firing interval in milliseconds.
    pub interval_ms: u64,
    /// Original cron/interval expression, if supplied.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
    /// Optional cap on total firings.
    #[serde(skip_serializing_if = "Option::is_none")]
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_fired_at_ns: Option<i64>,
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

/// Parses a lightweight schedule expression into an interval in milliseconds.
///
/// Supported formats:
/// - `"@every <N>ms"`, `"@every <N>s"`, `"@every <N>m"`, `"@every <N>h"`
/// - `"@minutely"`, `"@hourly"`, `"@daily"`
/// - Simple 5-field step cron: `"*/N * * * *"` (every N minutes) or `"* * * * *"` (every 1 minute)
///
/// # Errors
/// Returns [`BrokerError::InvalidArgument`] if the expression cannot be parsed or is below
/// [`MIN_INTERVAL_MS`].
pub fn parse_schedule_expr(expr: &str) -> BrokerResult<u64> {
    let trimmed = expr.trim();
    if let Some(rest) = trimmed.strip_prefix("@every ") {
        let token = rest.trim();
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
        return Ok(ms);
    }

    match trimmed {
        "@minutely" => return Ok(60_000),
        "@hourly" => return Ok(3_600_000),
        "@daily" => return Ok(86_400_000),
        _ => {}
    }

    // Simple 5-field cron: minute hour dom month dow
    let parts: Vec<&str> = trimmed.split_whitespace().collect();
    if parts.len() == 5 {
        if parts[0] == "*"
            && parts[1] == "*"
            && parts[2] == "*"
            && parts[3] == "*"
            && parts[4] == "*"
        {
            return Ok(60_000);
        }
        if let Some(step) = parts[0].strip_prefix("*/")
            && parts[1] == "*"
            && parts[2] == "*"
            && parts[3] == "*"
            && parts[4] == "*"
        {
            let mins = parse_pos_u64(step, expr)?;
            return Ok(mins.saturating_mul(60_000));
        }
        if parts[0] == "0"
            && let Some(step) = parts[1].strip_prefix("*/")
            && parts[2] == "*"
            && parts[3] == "*"
            && parts[4] == "*"
        {
            let hours = parse_pos_u64(step, expr)?;
            return Ok(hours.saturating_mul(3_600_000));
        }
    }

    Err(BrokerError::InvalidArgument(format!(
        "unsupported schedule expression '{expr}' (expected @every <N><ms|s|m|h>, @minutely/@hourly/@daily, or */N * * * *)"
    )))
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

/// Durable recurring event scheduler publishing periodic `CloudEvents` into Chaski streams.
pub struct EventScheduler {
    broker: Arc<Broker>,
    schedules: RwLock<HashMap<String, ScheduleRecord>>,
    store_path: Option<PathBuf>,
}

impl std::fmt::Debug for EventScheduler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventScheduler").finish_non_exhaustive()
    }
}

impl EventScheduler {
    /// Creates a new in-memory [`EventScheduler`] bound to `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            schedules: RwLock::new(HashMap::new()),
            store_path: None,
        }
    }

    /// Opens a durable [`EventScheduler`] persisting schedule state atomically at `store_path`.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if an existing schedules file cannot be read or parsed.
    pub fn open(broker: Arc<Broker>, store_path: PathBuf) -> BrokerResult<Self> {
        let mut initial = HashMap::new();
        if store_path.exists() {
            let raw = std::fs::read(&store_path).map_err(|e| {
                BrokerError::InvalidArgument(format!("failed to read schedules store: {e}"))
            })?;
            let saved: Vec<ScheduleRecord> = serde_json::from_slice(&raw).map_err(|e| {
                BrokerError::InvalidArgument(format!("failed to parse schedules store: {e}"))
            })?;
            for rec in saved {
                initial.insert(rec.id.clone(), rec);
            }
        }
        Ok(Self {
            broker,
            schedules: RwLock::new(initial),
            store_path: Some(store_path),
        })
    }

    fn persist_snapshot(&self, map: &HashMap<String, ScheduleRecord>) {
        let Some(path) = &self.store_path else {
            return;
        };
        let snapshot: Vec<&ScheduleRecord> = map.values().collect();
        let Ok(bytes) = serde_json::to_vec_pretty(&snapshot) else {
            return;
        };
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = path.with_extension("json.tmp");
        if std::fs::write(&tmp, &bytes).is_ok() {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
            }
            let _ = std::fs::rename(&tmp, path);
        }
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

        let interval_ms = if req.interval_ms > 0 {
            if req.interval_ms < MIN_INTERVAL_MS {
                return Err(BrokerError::InvalidArgument(format!(
                    "interval_ms {} is below minimum {MIN_INTERVAL_MS}ms",
                    req.interval_ms
                )));
            }
            req.interval_ms
        } else if let Some(expr) = req.cron.as_deref() {
            parse_schedule_expr(expr)?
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
        let now = now_ns();
        let cadence_ns = ms_to_ns(interval_ms);

        let rec = ScheduleRecord {
            id: id.clone(),
            namespace: namespace.clone(),
            stream: req.stream,
            event_type: req.event_type,
            partition_key: req.partition_key,
            payload: req.payload,
            interval_ms,
            cron: req.cron,
            max_runs: req.max_runs,
            paused: req.paused,
            run_count: 0,
            created_at_ns: now,
            next_fire_at_ns: now.saturating_add(cadence_ns),
            last_fired_at_ns: None,
        };

        {
            let mut map = self.schedules.write().await;
            map.insert(id, rec.clone());
            self.persist_snapshot(&map);
        }
        self.emit_timer_audit(&namespace, "chaski.timer.created", &rec)
            .await;
        Ok(rec)
    }

    /// Lists all registered schedules, optionally filtered by `namespace`.
    pub async fn list(&self, namespace: Option<&str>) -> Vec<ScheduleRecord> {
        let map = self.schedules.read().await;
        let mut out: Vec<ScheduleRecord> = map
            .values()
            .filter(|s| namespace.is_none_or(|ns| s.namespace == ns))
            .cloned()
            .collect();
        out.sort_by_key(|a| a.created_at_ns);
        out
    }

    /// Returns a single schedule by ID, if present.
    pub async fn get(&self, id: &str) -> Option<ScheduleRecord> {
        self.schedules.read().await.get(id).cloned()
    }

    /// Pauses an existing schedule.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if the schedule does not exist.
    pub async fn pause(&self, id: &str) -> BrokerResult<ScheduleRecord> {
        let rec = {
            let mut map = self.schedules.write().await;
            let entry = map.get_mut(id).ok_or_else(|| {
                BrokerError::InvalidArgument(format!("schedule '{id}' not found"))
            })?;
            entry.paused = true;
            let cloned = entry.clone();
            self.persist_snapshot(&map);
            cloned
        };
        self.emit_timer_audit(&rec.namespace, "chaski.timer.paused", &rec)
            .await;
        Ok(rec)
    }

    /// Resumes a paused schedule and resets `next_fire_at_ns` relative to now (coalescing missed fires).
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if the schedule does not exist.
    pub async fn resume(&self, id: &str) -> BrokerResult<ScheduleRecord> {
        let rec = {
            let mut map = self.schedules.write().await;
            let entry = map.get_mut(id).ok_or_else(|| {
                BrokerError::InvalidArgument(format!("schedule '{id}' not found"))
            })?;
            entry.paused = false;
            entry.next_fire_at_ns = now_ns().saturating_add(ms_to_ns(entry.interval_ms));
            let cloned = entry.clone();
            self.persist_snapshot(&map);
            cloned
        };
        self.emit_timer_audit(&rec.namespace, "chaski.timer.resumed", &rec)
            .await;
        Ok(rec)
    }

    /// Deletes a schedule by ID.
    pub async fn delete(&self, id: &str) -> bool {
        let removed = {
            let mut map = self.schedules.write().await;
            let item = map.remove(id);
            if item.is_some() {
                self.persist_snapshot(&map);
            }
            item
        };
        if let Some(rec) = removed {
            self.emit_timer_audit(&rec.namespace, "chaski.timer.deleted", &rec)
                .await;
            true
        } else {
            false
        }
    }

    /// Manually triggers a single immediate firing of schedule `id` (even if paused).
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if not found, or any publish error.
    pub async fn trigger_now(&self, id: &str) -> BrokerResult<FireResult> {
        let now = now_ns();
        let (rec, run_number) = {
            let mut map = self.schedules.write().await;
            let entry = map.get_mut(id).ok_or_else(|| {
                BrokerError::InvalidArgument(format!("schedule '{id}' not found"))
            })?;
            entry.run_count = entry.run_count.saturating_add(1);
            entry.last_fired_at_ns = Some(now);
            entry.next_fire_at_ns = now.saturating_add(ms_to_ns(entry.interval_ms));
            if let Some(max) = entry.max_runs
                && entry.run_count >= max
            {
                entry.paused = true;
            }
            let out = (entry.clone(), entry.run_count);
            self.persist_snapshot(&map);
            out
        };
        self.publish_fire(&rec, run_number, now).await
    }

    /// Evaluates all schedules at `current_ns` and fires every due, non-paused schedule once
    /// (coalescing any missed intervals).
    pub async fn tick_once(&self, current_ns: i64) -> Vec<FireResult> {
        // A clustered follower cannot publish. Keep the state for the leader.
        if !self.broker.accepts_writes() {
            return Vec::new();
        }
        let due: Vec<(ScheduleRecord, u64)> = {
            let mut map = self.schedules.write().await;
            let mut ready = Vec::new();
            for entry in map.values_mut() {
                if entry.paused || entry.next_fire_at_ns > current_ns {
                    continue;
                }
                entry.run_count = entry.run_count.saturating_add(1);
                entry.last_fired_at_ns = Some(current_ns);
                // Coalesce missed fires: advance from current_ns rather than catching up in a burst.
                entry.next_fire_at_ns = current_ns.saturating_add(ms_to_ns(entry.interval_ms));
                if let Some(max) = entry.max_runs
                    && entry.run_count >= max
                {
                    entry.paused = true;
                }
                ready.push((entry.clone(), entry.run_count));
            }
            if !ready.is_empty() {
                self.persist_snapshot(&map);
            }
            ready
        };

        let mut results = Vec::with_capacity(due.len());
        for (rec, run_number) in due {
            if let Ok(fired) = self.publish_fire(&rec, run_number, current_ns).await {
                results.push(fired);
            }
        }
        results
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

        let event_id = format!("{}-run-{run_number}", rec.id);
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

        let result = FireResult {
            schedule_id: rec.id.clone(),
            run_number,
            event_id,
            sequence: outcome.sequence,
        };
        self.emit_timer_audit(&rec.namespace, "chaski.timer.fired", &result)
            .await;
        Ok(result)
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
