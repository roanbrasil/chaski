//! MCP Event Triggers: cursor-based `events/poll` and HMAC-SHA256 signed serverless webhooks
//! with SSRF CIDR protection, retry, DLQ routing, and session context hydration.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chaski_auth::outbound_client;
use chaski_core::{Broker, Durable, Registry, normalize_namespace, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::error::{McpError, McpResult};
use crate::ssrf::validate_upstream_url;

/// Pages that one poll may read. A page holds at most 200 records.
const MAX_POLL_PAGES: usize = 64;

/// Place in a stream where `events/poll` goes on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PollCursor {
    /// Next sequence of a stream with one partition. `1` starts any stream.
    Sequence(u64),
    /// Next sequence of each partition, as `partition:sequence,...`. Clients send it back as is.
    Partitions(String),
}

/// Parameters for MCP `events/poll` (cursor-based event pull).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventsPollParams {
    /// Target namespace (defaults to `"default"`).
    #[serde(default = "default_ns")]
    pub namespace: String,
    /// Target stream name.
    pub stream: String,
    /// `nextCursor` of the last poll. The default, `1`, starts at the first event.
    #[serde(default = "default_cursor")]
    pub cursor: PollCursor,
    /// Maximum events to return (`1..=200`, default `50`).
    #[serde(default = "default_limit")]
    pub limit: usize,
    /// Optional wildcard `event_type` filters (e.g. `["order.*", "*.failed"]`).
    #[serde(default)]
    pub event_type_filter: Vec<String>,
}

fn default_ns() -> String {
    "default".to_owned()
}

const fn default_cursor() -> PollCursor {
    PollCursor::Sequence(1)
}

const fn default_limit() -> usize {
    50
}

/// Hydrated event item returned by `events/poll` or delivered via HMAC webhook.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerEventItem {
    /// Partition of the event. Sequences count within it.
    #[serde(default)]
    pub partition: u32,
    /// Log sequence number.
    pub sequence: u64,
    /// `CloudEvents` ID.
    pub id: String,
    /// `CloudEvents` type.
    pub event_type: String,
    /// Event source.
    pub source: String,
    /// Decoded JSON payload (or UTF-8 string fallback).
    pub payload: Value,
    /// Session hydration context for stateless/serverless agents.
    pub session_context: Value,
    /// Timestamp in nanoseconds.
    pub timestamp_ns: i64,
}

/// Response returned by MCP `events/poll`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventsPollResult {
    /// Matched events, in log order within each partition.
    pub events: Vec<TriggerEventItem>,
    /// Cursor to pass on the next `events/poll` request.
    pub next_cursor: PollCursor,
    /// `true` if more events may be available immediately.
    pub has_more: bool,
}

/// Configuration for an HMAC-SHA256 signed serverless webhook trigger.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookTriggerConfig {
    /// Unique trigger identifier.
    pub id: String,
    /// Source namespace.
    #[serde(default = "default_ns")]
    pub namespace: String,
    /// Source stream to watch.
    pub stream: String,
    /// Optional wildcard `event_type` filters (empty = all events).
    #[serde(default)]
    pub event_type_filter: Vec<String>,
    /// Destination serverless webhook URL (validated by SSRF CIDR guard).
    pub url: String,
    /// Shared secret for `X-Chaski-Signature-256: t=<ts>,v1=<hmac_hex>` (redacted on list).
    #[serde(default, skip_serializing)]
    pub signing_secret: String,
    /// Maximum retry attempts before routing to `<stream>.webhook.dlq`.
    #[serde(default = "default_retries")]
    pub max_retries: u32,
    /// Opt-in flag to allow private/loopback URLs (default `false` — SSRF active).
    #[serde(default)]
    pub allow_private_urls: bool,
}

const fn default_retries() -> u32 {
    3
}

/// Public summary of a registered webhook trigger (redacts `signing_secret`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookTriggerSummary {
    /// Trigger ID.
    pub id: String,
    /// Source namespace.
    pub namespace: String,
    /// Source stream.
    pub stream: String,
    /// Event-type filter patterns.
    pub event_type_filter: Vec<String>,
    /// Destination URL.
    pub url: String,
    /// Next event awaiting delivery.
    pub next_cursor: PollCursor,
    /// Total successfully delivered events.
    pub delivered_total: u64,
    /// Total permanently failed deliveries sent to DLQ.
    pub dlq_total: u64,
}

/// Result of dispatching pending events for a webhook trigger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebhookDeliveryReport {
    /// Trigger ID.
    pub trigger_id: String,
    /// Successfully delivered events in this dispatch batch.
    pub delivered_count: usize,
    /// Permanently failed events routed to `<stream>.webhook.dlq`.
    pub dlq_count: usize,
    /// Updated cursor after this batch.
    pub next_cursor: PollCursor,
}

/// Computes `X-Chaski-Signature-256` header (`t=<timestamp_secs>,v1=<hmac_sha256_hex>`).
#[must_use]
pub fn sign_webhook_payload(secret: &str, timestamp_secs: u64, body: &[u8]) -> String {
    let sig = compute_webhook_hmac(secret.as_bytes(), timestamp_secs, body);
    format!("t={timestamp_secs},v1={sig}")
}

/// Verifies an `X-Chaski-Signature-256` header against `secret` and `body` in constant time.
#[must_use]
pub fn verify_webhook_signature(secret: &str, signature_header: &str, body: &[u8]) -> bool {
    let mut ts_val: Option<u64> = None;
    let mut v1_val: Option<&str> = None;
    for part in signature_header.split(',') {
        let trimmed = part.trim();
        if let Some(t) = trimmed.strip_prefix("t=") {
            ts_val = t.parse::<u64>().ok();
        } else if let Some(v) = trimmed.strip_prefix("v1=") {
            v1_val = Some(v);
        }
    }
    let (Some(ts), Some(provided)) = (ts_val, v1_val) else {
        return false;
    };
    let expected = compute_webhook_hmac(secret.as_bytes(), ts, body);
    constant_time_eq(expected.as_bytes(), provided.as_bytes())
}

fn compute_webhook_hmac(key: &[u8], timestamp_secs: u64, body: &[u8]) -> String {
    const BLOCK: usize = 64;
    let mut k_block = [0u8; BLOCK];
    if key.len() > BLOCK {
        let hashed = Sha256::digest(key);
        k_block[..32].copy_from_slice(&hashed);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }
    let mut i_pad = [0x36u8; BLOCK];
    let mut o_pad = [0x5cu8; BLOCK];
    for i in 0..BLOCK {
        i_pad[i] ^= k_block[i];
        o_pad[i] ^= k_block[i];
    }
    let ts_prefix = format!("{timestamp_secs}.");
    let mut inner = Sha256::new();
    inner.update(i_pad);
    inner.update(ts_prefix.as_bytes());
    inner.update(body);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(o_pad);
    outer.update(inner_hash);
    let mac = outer.finalize();

    let mut hex = String::with_capacity(64);
    for b in mac {
        use std::fmt::Write as _;
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Positions of a reader: the next sequence in each partition.
type Positions = BTreeMap<u32, u64>;

impl PollCursor {
    /// Reads the cursor of a stream with `partitions` partitions. Those it does not name start at
    /// their first event.
    fn positions(&self, partitions: u32) -> McpResult<Positions> {
        let invalid = |why: &str| McpError::InvalidParams(format!("invalid cursor: {why}"));
        match self {
            Self::Sequence(next) if partitions == 1 || *next <= 1 => {
                Ok(Positions::from([(0, (*next).max(1))]))
            }
            Self::Sequence(next) => Err(invalid(&format!(
                "a number cannot name a place in {partitions} partitions; send nextCursor as it was \
                 returned, or 1 to start again. If the stream had one partition until now, send \"0:{next}\""
            ))),
            Self::Partitions(text) => {
                let mut positions = Positions::new();
                for part in text.split(',') {
                    let (partition, next) = part
                        .split_once(':')
                        .and_then(|(p, n)| Some((p.parse::<u32>().ok()?, n.parse::<u64>().ok()?)))
                        .ok_or_else(|| invalid("expected \"partition:sequence,...\""))?;
                    if partition >= partitions {
                        return Err(invalid("the stream does not have that partition"));
                    }
                    if positions.insert(partition, next.max(1)).is_some() {
                        return Err(invalid("a partition appears twice"));
                    }
                }
                Ok(positions)
            }
        }
    }

    /// One partition keeps the number that clients already know.
    fn new(positions: &Positions) -> Self {
        if positions.len() == 1
            && let Some(next) = positions.get(&0)
        {
            return Self::Sequence(*next);
        }
        let parts: Vec<String> = positions.iter().map(|(p, n)| format!("{p}:{n}")).collect();
        Self::Partitions(parts.join(","))
    }
}

/// Polls events from `broker` starting at `params.cursor` with optional wildcard filtering
/// and session context hydration.
///
/// # Errors
/// Returns [`McpError::InvalidParams`] if the cursor does not fit the stream, or
/// [`McpError::Broker`] if the stream does not exist or cannot be read.
pub async fn poll_stream_events(
    broker: &Broker,
    params: &EventsPollParams,
) -> McpResult<EventsPollResult> {
    let meta = broker.stream_metadata(&params.namespace, &params.stream)?;
    let start = params.cursor.positions(meta.config.partitions)?;
    let (result, _) = poll_from(broker, params, &start, 1).await?;
    Ok(result)
}

/// Polls from `start`. Partitions that it does not name start at `other`.
async fn poll_from(
    broker: &Broker,
    params: &EventsPollParams,
    start: &Positions,
    other: u64,
) -> McpResult<(EventsPollResult, Positions)> {
    let ns = normalize_namespace(&params.namespace);
    let limit = params.limit.clamp(1, 200);
    let mut scan = broker
        .scan_events(&ns, &params.stream, |p| {
            start.get(&p).copied().unwrap_or(other)
        })
        .await?;

    let mut seen = 0;
    let mut events = Vec::new();
    // Expired events fill pages without being seen. The cursor still moves past them.
    for _ in 0..MAX_POLL_PAGES {
        if seen >= limit {
            break;
        }
        let Some(page) = scan.next_page(broker, limit - seen).await? else {
            break;
        };
        seen += page.len();
        for d in page {
            let Some(env) = d.event else { continue };
            if !matches_any_glob(&params.event_type_filter, &env.event_type) {
                continue;
            }
            let payload = serde_json::from_slice(&env.payload)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&env.payload).into()));
            events.push(TriggerEventItem {
                partition: d.partition,
                sequence: d.sequence,
                session_context: json!({
                    "namespace": ns,
                    "stream": params.stream,
                    "task_id": env.task_id,
                    "correlation_id": env.correlation_id,
                    "causation_id": env.causation_id,
                    "sender": env.sender,
                    "traceparent": env.traceparent,
                }),
                id: env.id,
                event_type: env.event_type,
                source: env.source,
                payload,
                timestamp_ns: env.time_ns,
            });
        }
    }

    let positions: Positions = scan.positions().collect();
    let result = EventsPollResult {
        events,
        next_cursor: PollCursor::new(&positions),
        has_more: !scan.is_done(),
    };
    Ok((result, positions))
}

/// Saved form of a trigger. The secret is a separate field because `config` never serializes it.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TriggerState {
    config: WebhookTriggerConfig,
    signing_secret: String,
    /// The lowest of `positions`. Versions up to 0.10.2 know only this field, so after a downgrade
    /// they repeat events and do not lose any.
    next_cursor: u64,
    /// Empty in triggers saved by those versions.
    #[serde(default)]
    positions: Positions,
    delivered_total: u64,
    dlq_total: u64,
}

/// Manages HMAC-SHA256 signed serverless webhook triggers with SSRF guard and DLQ fallback.
#[derive(Debug)]
pub struct WebhookTriggerManager {
    broker: Arc<Broker>,
    triggers: Registry<TriggerState>,
}

impl WebhookTriggerManager {
    /// Creates a new [`WebhookTriggerManager`] bound to `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            triggers: Registry::default(),
        }
    }

    /// Restores the triggers and cursors saved in `durable` and keeps it up to date.
    ///
    /// # Errors
    /// Returns [`McpError::Broker`] if saved triggers cannot be read.
    pub fn with_durable(mut self, durable: Durable) -> McpResult<Self> {
        self.triggers = Registry::open(durable)?;
        Ok(self)
    }

    /// Registers a new HMAC-signed webhook trigger after enforcing SSRF CIDR rules.
    ///
    /// # Errors
    /// Returns [`McpError::InvalidParams`] or [`McpError::SsrfBlocked`].
    pub async fn register(
        &self,
        mut config: WebhookTriggerConfig,
    ) -> McpResult<WebhookTriggerSummary> {
        if config.id.trim().is_empty() || config.stream.trim().is_empty() {
            return Err(McpError::InvalidParams(
                "trigger 'id' and 'stream' must be non-empty".to_owned(),
            ));
        }
        if config.signing_secret.is_empty() {
            return Err(McpError::InvalidParams(
                "trigger 'signing_secret' must be non-empty for HMAC-SHA256 signing".to_owned(),
            ));
        }
        validate_upstream_url(&config.url, config.allow_private_urls)?;
        config.namespace = normalize_namespace(&config.namespace);

        let st = TriggerState {
            signing_secret: config.signing_secret.clone(),
            config: config.clone(),
            next_cursor: 1,
            positions: Positions::new(),
            delivered_total: 0,
            dlq_total: 0,
        };
        let summary = to_summary(&st);
        self.triggers
            .change(|map| Ok(map.insert(config.id, st)))
            .await?;
        Ok(summary)
    }

    /// Unregisters a webhook trigger by `id`.
    ///
    /// # Errors
    /// Returns [`McpError::Broker`] if the removal cannot be saved.
    pub async fn unregister(&self, id: &str) -> McpResult<bool> {
        let removed = self.triggers.change(|map| Ok(map.remove(id).is_some()));
        Ok(removed.await?)
    }

    /// Lists all registered webhook triggers (redacting signing secrets).
    pub fn list(&self) -> Vec<WebhookTriggerSummary> {
        let mut list: Vec<WebhookTriggerSummary> = self
            .triggers
            .read(|map| map.values().map(to_summary).collect());
        list.sort_by(|a, b| a.id.cmp(&b.id));
        list
    }

    /// Dispatches all pending events for `trigger_id` to its signed webhook endpoint.
    ///
    /// # Errors
    /// Returns [`McpError::NotFound`] or [`McpError::Broker`].
    pub async fn dispatch_pending(&self, trigger_id: &str) -> McpResult<WebhookDeliveryReport> {
        // Only the leader can save the cursor. Another member would deliver the events again.
        self.broker.ready_leader().await?;
        let snapshot = self
            .triggers
            .get(trigger_id)
            .ok_or_else(|| McpError::NotFound(format!("webhook trigger '{trigger_id}'")))?;

        let (poll, positions) = poll_from(
            &self.broker,
            &EventsPollParams {
                namespace: snapshot.config.namespace.clone(),
                stream: snapshot.config.stream.clone(),
                cursor: default_cursor(),
                limit: 100,
                event_type_filter: snapshot.config.event_type_filter.clone(),
            },
            &snapshot.positions,
            // A partition added later starts at its first event.
            if snapshot.positions.is_empty() {
                snapshot.next_cursor
            } else {
                1
            },
        )
        .await?;

        if snapshot.positions.is_empty() && snapshot.next_cursor > 1 && positions.len() > 1 {
            tracing::warn!(trigger = trigger_id, stream = %snapshot.config.stream,
                sequence = snapshot.next_cursor,
                "an earlier version saved one position for all partitions and may have skipped events; \
                 register the trigger again to deliver the stream from its start");
        }

        let client = outbound_client(Duration::from_secs(5), snapshot.config.allow_private_urls)
            .map_err(|e| McpError::Upstream {
                server: trigger_id.to_owned(),
                message: format!("failed to build HTTP client: {e}"),
            })?;
        let mut delivered_count = 0usize;
        let mut dlq_count = 0usize;
        let retries = snapshot.config.max_retries.max(1);

        for item in &poll.events {
            let body = serde_json::to_vec(item)?;
            let ts_secs = u64::try_from(now_ns() / 1_000_000_000).unwrap_or(0);
            let sig = sign_webhook_payload(&snapshot.signing_secret, ts_secs, &body);

            let mut ok = false;
            for _ in 0..retries {
                let res = client
                    .post(&snapshot.config.url)
                    .header("Content-Type", "application/json")
                    .header("X-Chaski-Signature-256", &sig)
                    .header("X-Chaski-Trigger-Id", &snapshot.config.id)
                    .body(body.clone())
                    .send()
                    .await;
                if let Ok(resp) = res
                    && resp.status().is_success()
                {
                    ok = true;
                    break;
                }
            }

            if ok {
                delivered_count += 1;
            } else {
                dlq_count += 1;
                self.send_to_webhook_dlq(&snapshot.config, item).await;
            }
        }

        self.triggers
            .change(|map| {
                if let Some(st) = map.get_mut(trigger_id) {
                    st.next_cursor = positions.values().copied().min().unwrap_or(1);
                    st.positions = positions;
                    st.delivered_total = st.delivered_total.saturating_add(delivered_count as u64);
                    st.dlq_total = st.dlq_total.saturating_add(dlq_count as u64);
                }
                Ok(())
            })
            .await?;

        Ok(WebhookDeliveryReport {
            trigger_id: trigger_id.to_owned(),
            delivered_count,
            dlq_count,
            next_cursor: poll.next_cursor,
        })
    }

    async fn send_to_webhook_dlq(&self, cfg: &WebhookTriggerConfig, item: &TriggerEventItem) {
        let dlq_stream = format!("{}.webhook.dlq", cfg.stream);
        let mut sc = StreamConfig::new(&cfg.namespace, &dlq_stream);
        sc.schemaless = true;
        let _ = self.broker.create_stream(sc);

        let Ok(payload) = serde_json::to_vec(&json!({
            "trigger_id": cfg.id,
            "url": cfg.url,
            "event": item,
        })) else {
            return;
        };

        let env = CloudEventEnvelope {
            id: Uuid::now_v7().to_string(),
            source: "chaski://gateway/mcp/triggers".to_owned(),
            specversion: "1.0".to_owned(),
            event_type: "chaski.webhook.delivery_failed".to_owned(),
            datacontenttype: "application/json".to_owned(),
            payload: payload.into(),
            ..CloudEventEnvelope::default()
        };
        let _ = self.broker.publish(&cfg.namespace, &dlq_stream, env).await;
    }
}

fn to_summary(st: &TriggerState) -> WebhookTriggerSummary {
    WebhookTriggerSummary {
        id: st.config.id.clone(),
        namespace: st.config.namespace.clone(),
        stream: st.config.stream.clone(),
        event_type_filter: st.config.event_type_filter.clone(),
        url: st.config.url.clone(),
        next_cursor: if st.positions.is_empty() {
            PollCursor::Sequence(st.next_cursor)
        } else {
            PollCursor::new(&st.positions)
        },
        delivered_total: st.delivered_total,
        dlq_total: st.dlq_total,
    }
}

fn matches_any_glob(patterns: &[String], value: &str) -> bool {
    if patterns.is_empty() {
        return true;
    }
    patterns.iter().any(|p| glob_match(p, value))
}

fn glob_match(pattern: &str, value: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let v: Vec<char> = value.chars().collect();
    let (mut pi, mut vi) = (0usize, 0usize);
    let (mut star, mut m) = (None, 0usize);
    while vi < v.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == v[vi]) {
            pi += 1;
            vi += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some(pi);
            m = vi;
            pi += 1;
        } else if let Some(s) = star {
            pi = s + 1;
            m += 1;
            vi = m;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_trigger_saved_by_an_earlier_version_keeps_its_place() {
        let saved = json!({
            "config": { "id": "t", "stream": "s", "url": "https://example.com" },
            "signing_secret": "k", "next_cursor": 7, "delivered_total": 6, "dlq_total": 0,
        });
        let mut state: TriggerState = serde_json::from_value(saved).unwrap();
        assert_eq!(to_summary(&state).next_cursor, PollCursor::Sequence(7));
        state.positions = Positions::from([(0, 9), (1, 4)]);
        let text = PollCursor::Partitions("0:9,1:4".to_owned());
        assert_eq!(to_summary(&state).next_cursor, text);
        assert_eq!(text.positions(2).unwrap(), state.positions);
    }
}
