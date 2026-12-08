//! Ordered publish/delivery Interceptor Chain with built-in agent safety guards.
//!
//! **Security invariant:** Built-in interceptors inspect ONLY authenticated envelope
//! headers and typed metadata — never untrusted free-form payload text.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use chaski_core::now_ns;
use chaski_proto::v1::CloudEventEnvelope;

use crate::error::{AgentError, AgentResult};

/// Context passed to [`Interceptor`] hooks.
#[derive(Debug, Clone)]
pub struct InterceptorContext {
    /// Target namespace.
    pub namespace: String,
    /// Target stream name.
    pub stream: String,
    /// Current timestamp in nanoseconds (injectable for deterministic tests).
    pub now_ns: i64,
}

impl InterceptorContext {
    /// Creates a new [`InterceptorContext`] stamped with the current UTC time.
    #[must_use]
    pub fn now(namespace: impl Into<String>, stream: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            stream: stream.into(),
            now_ns: now_ns(),
        }
    }
}

/// Pluggable interceptor trait executed on publish and/or delivery.
pub trait Interceptor: Send + Sync {
    /// Unique interceptor name for diagnostics and audit events.
    fn name(&self) -> &'static str;

    /// Runs before an event is appended to the log.
    ///
    /// # Errors
    /// Returns [`AgentError::InterceptorRejected`] to block the publish.
    fn on_publish(
        &self,
        _ctx: &InterceptorContext,
        _event: &mut CloudEventEnvelope,
    ) -> AgentResult<()> {
        Ok(())
    }

    /// Runs before a committed event is delivered to a consumer.
    ///
    /// # Errors
    /// Returns [`AgentError::InterceptorRejected`] to block delivery.
    fn on_deliver(
        &self,
        _ctx: &InterceptorContext,
        _event: &mut CloudEventEnvelope,
    ) -> AgentResult<()> {
        Ok(())
    }
}

/// Ordered pipeline of [`Interceptor`]s.
#[derive(Default)]
pub struct InterceptorChain {
    interceptors: Vec<Arc<dyn Interceptor>>,
}

impl std::fmt::Debug for InterceptorChain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<&str> = self.interceptors.iter().map(|i| i.name()).collect();
        f.debug_struct("InterceptorChain")
            .field("interceptors", &names)
            .finish()
    }
}

impl InterceptorChain {
    /// Creates an empty [`InterceptorChain`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends an interceptor to the chain.
    pub fn push(&mut self, interceptor: Arc<dyn Interceptor>) {
        self.interceptors.push(interceptor);
    }

    /// Executes every interceptor's `on_publish` hook in order.
    ///
    /// # Errors
    /// Returns the first [`AgentError::InterceptorRejected`] encountered.
    pub fn run_publish(
        &self,
        ctx: &InterceptorContext,
        event: &mut CloudEventEnvelope,
    ) -> AgentResult<()> {
        for ic in &self.interceptors {
            ic.on_publish(ctx, event)?;
        }
        Ok(())
    }

    /// Executes every interceptor's `on_deliver` hook in order.
    ///
    /// # Errors
    /// Returns the first [`AgentError::InterceptorRejected`] encountered.
    pub fn run_deliver(
        &self,
        ctx: &InterceptorContext,
        event: &mut CloudEventEnvelope,
    ) -> AgentResult<()> {
        for ic in &self.interceptors {
            ic.on_deliver(ctx, event)?;
        }
        Ok(())
    }
}

// --- Built-in Interceptors ---

/// Halts runaway agent loops by enforcing `hop_count <= max_hops` and detecting
/// `causation_id` cycles within a `task_id`.
#[derive(Debug)]
pub struct LoopDetectionInterceptor {
    max_hops: u32,
    /// Maps `task_id -> set of seen event IDs` to detect direct or indirect cycles.
    seen_by_task: Mutex<HashMap<String, HashSet<String>>>,
}

impl LoopDetectionInterceptor {
    /// Creates a [`LoopDetectionInterceptor`] with the given `max_hops` ceiling.
    #[must_use]
    pub fn new(max_hops: u32) -> Self {
        Self {
            max_hops,
            seen_by_task: Mutex::new(HashMap::new()),
        }
    }
}

impl Interceptor for LoopDetectionInterceptor {
    fn name(&self) -> &'static str {
        "loop_detection"
    }

    fn on_publish(
        &self,
        _ctx: &InterceptorContext,
        event: &mut CloudEventEnvelope,
    ) -> AgentResult<()> {
        if event.hop_count > self.max_hops {
            return Err(AgentError::InterceptorRejected {
                interceptor: self.name().to_owned(),
                reason: format!(
                    "hop_count {} exceeds max_hops {}",
                    event.hop_count, self.max_hops
                ),
            });
        }

        if !event.id.is_empty() && event.id == event.causation_id {
            return Err(AgentError::InterceptorRejected {
                interceptor: self.name().to_owned(),
                reason: format!("self-causation cycle detected for event '{}'", event.id),
            });
        }

        if !event.task_id.is_empty() && !event.id.is_empty() {
            let mut guard = self
                .seen_by_task
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let seen = guard.entry(event.task_id.clone()).or_default();
            if !seen.insert(event.id.clone()) && !event.causation_id.is_empty() {
                return Err(AgentError::InterceptorRejected {
                    interceptor: self.name().to_owned(),
                    reason: format!(
                        "causation cycle detected in task '{}' on event '{}'",
                        event.task_id, event.id
                    ),
                });
            }
        }

        Ok(())
    }
}

/// Rejects events whose envelope `deadline_ns` has already passed.
#[derive(Debug, Default, Clone, Copy)]
pub struct DeadlineInterceptor;

impl Interceptor for DeadlineInterceptor {
    fn name(&self) -> &'static str {
        "deadline"
    }

    fn on_publish(
        &self,
        ctx: &InterceptorContext,
        event: &mut CloudEventEnvelope,
    ) -> AgentResult<()> {
        if event.deadline_ns > 0 && ctx.now_ns > event.deadline_ns {
            return Err(AgentError::InterceptorRejected {
                interceptor: self.name().to_owned(),
                reason: format!(
                    "event deadline {} exceeded (now={})",
                    event.deadline_ns, ctx.now_ns
                ),
            });
        }
        Ok(())
    }
}

/// Enforces token and USD cost ceilings carried in `event.budget`.
#[derive(Debug, Default, Clone, Copy)]
pub struct BudgetInterceptor;

impl Interceptor for BudgetInterceptor {
    fn name(&self) -> &'static str {
        "budget"
    }

    fn on_publish(
        &self,
        _ctx: &InterceptorContext,
        event: &mut CloudEventEnvelope,
    ) -> AgentResult<()> {
        if let Some(b) = &event.budget {
            if b.max_input_tokens > 0 && b.spent_input_tokens > b.max_input_tokens {
                return Err(AgentError::InterceptorRejected {
                    interceptor: self.name().to_owned(),
                    reason: format!(
                        "input token budget exceeded ({} > {})",
                        b.spent_input_tokens, b.max_input_tokens
                    ),
                });
            }
            if b.max_output_tokens > 0 && b.spent_output_tokens > b.max_output_tokens {
                return Err(AgentError::InterceptorRejected {
                    interceptor: self.name().to_owned(),
                    reason: format!(
                        "output token budget exceeded ({} > {})",
                        b.spent_output_tokens, b.max_output_tokens
                    ),
                });
            }
            if b.max_cost_usd_micros > 0 && b.spent_cost_usd_micros > b.max_cost_usd_micros {
                return Err(AgentError::InterceptorRejected {
                    interceptor: self.name().to_owned(),
                    reason: format!(
                        "USD cost budget exceeded ({} > {} micros)",
                        b.spent_cost_usd_micros, b.max_cost_usd_micros
                    ),
                });
            }
        }
        Ok(())
    }
}

/// Fixed-window per-sender rate limiter.
#[derive(Debug)]
pub struct RateLimitInterceptor {
    max_per_window: u32,
    window_ns: i64,
    buckets: Mutex<HashMap<String, (i64, u32)>>,
}

impl RateLimitInterceptor {
    /// Creates a rate limiter allowing `max_per_window` events per `window_ms` per sender.
    #[must_use]
    pub fn new(max_per_window: u32, window_ms: u64) -> Self {
        let duration_ns = i64::try_from(window_ms.saturating_mul(1_000_000)).unwrap_or(i64::MAX);
        Self {
            max_per_window,
            window_ns: duration_ns.max(1),
            buckets: Mutex::new(HashMap::new()),
        }
    }
}

impl Interceptor for RateLimitInterceptor {
    fn name(&self) -> &'static str {
        "rate_limit"
    }

    fn on_publish(
        &self,
        ctx: &InterceptorContext,
        event: &mut CloudEventEnvelope,
    ) -> AgentResult<()> {
        let key = if event.sender.is_empty() {
            event.source.clone()
        } else {
            event.sender.clone()
        };
        let mut guard = self
            .buckets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.entry(key.clone()).or_insert((ctx.now_ns, 0));
        if ctx.now_ns.saturating_sub(entry.0) >= self.window_ns {
            *entry = (ctx.now_ns, 1);
            return Ok(());
        }
        if entry.1 >= self.max_per_window {
            return Err(AgentError::InterceptorRejected {
                interceptor: self.name().to_owned(),
                reason: format!(
                    "sender '{key}' exceeded rate limit of {}",
                    self.max_per_window
                ),
            });
        }
        entry.1 = entry.1.saturating_add(1);
        Ok(())
    }
}

/// Action taken by [`PiiPolicyInterceptor`] when `x-chaski-pii-fields` is present.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PiiAction {
    /// Allow and stamp `x-chaski-pii-audited = "true"`.
    Audit,
    /// Block the event from being published/delivered.
    Block,
    /// Redact tagged JSON fields in-place to `"[REDACTED]"`.
    Redact,
}

/// Enforces PII governance using the broker-stamped `x-chaski-pii-fields` header.
#[derive(Debug, Clone, Copy)]
pub struct PiiPolicyInterceptor {
    action: PiiAction,
}

impl PiiPolicyInterceptor {
    /// Creates a [`PiiPolicyInterceptor`] with the given [`PiiAction`].
    #[must_use]
    pub const fn new(action: PiiAction) -> Self {
        Self { action }
    }
}

impl Interceptor for PiiPolicyInterceptor {
    fn name(&self) -> &'static str {
        "pii_policy"
    }

    fn on_publish(
        &self,
        _ctx: &InterceptorContext,
        event: &mut CloudEventEnvelope,
    ) -> AgentResult<()> {
        let Some(pii_header) = event.headers.get("x-chaski-pii-fields").cloned() else {
            return Ok(());
        };
        let fields: Vec<&str> = pii_header.split(',').filter(|s| !s.is_empty()).collect();
        if fields.is_empty() {
            return Ok(());
        }

        match self.action {
            PiiAction::Audit => {
                event
                    .headers
                    .insert("x-chaski-pii-audited".to_owned(), "true".to_owned());
                Ok(())
            }
            PiiAction::Block => Err(AgentError::InterceptorRejected {
                interceptor: self.name().to_owned(),
                reason: format!("stream policy blocks PII fields: {}", fields.join(", ")),
            }),
            PiiAction::Redact => {
                if let Ok(mut json) = serde_json::from_slice::<serde_json::Value>(&event.payload) {
                    for path in &fields {
                        redact_json_path(&mut json, path);
                    }
                    if let Ok(bytes) = serde_json::to_vec(&json) {
                        event.payload = bytes.into();
                        event
                            .headers
                            .insert("x-chaski-pii-redacted".to_owned(), "true".to_owned());
                    }
                }
                Ok(())
            }
        }
    }
}

fn redact_json_path(val: &mut serde_json::Value, path: &str) {
    let mut parts = path.split('.');
    let Some(first) = parts.next() else {
        return;
    };
    let rest: Vec<&str> = parts.collect();
    if let Some(obj) = val.as_object_mut()
        && let Some(slot) = obj.get_mut(first)
    {
        if rest.is_empty() {
            *slot = serde_json::Value::String("[REDACTED]".to_owned());
        } else {
            redact_json_path(slot, &rest.join("."));
        }
    }
}
