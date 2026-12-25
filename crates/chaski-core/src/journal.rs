//! Durable Execution Journal (`_sys.journal.<task_id>`) for crash-safe stateless agents
//! and LLM result caching keyed by `input_event_id`.

use std::sync::Arc;

use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::broker::Broker;
use crate::envelope::now_ns;
use crate::error::{BrokerError, BrokerResult};

/// Single durable step recorded in `_sys.journal.<task_id>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalStep {
    /// Owning task ID.
    pub task_id: String,
    /// Deterministic step key (e.g. `"llm:classify"`, `"tool:stripe_charge"`).
    pub step_key: String,
    /// Optional triggering input event ID (for LLM result caching on redelivery).
    #[serde(default)]
    pub input_event_id: String,
    /// Step category (`"llm"`, `"tool"`, `"state"`, `"side_effect"`).
    #[serde(default = "default_kind")]
    pub kind: String,
    /// Persisted step output JSON.
    pub result: Value,
    /// Commit timestamp in nanoseconds.
    pub timestamp_ns: i64,
}

fn default_kind() -> String {
    "step".to_owned()
}

/// Broker-backed durable execution journal storing step results in `_sys.journal.<task_id>`.
#[derive(Debug, Clone)]
pub struct ExecutionJournal {
    broker: Arc<Broker>,
}

impl ExecutionJournal {
    /// Creates an [`ExecutionJournal`] backed by `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self { broker }
    }

    fn stream_name(task_id: &str) -> String {
        format!("_sys.journal.{task_id}")
    }

    /// Durably records a step result for `(task_id, step_key)`.
    ///
    /// If `step_key` was already recorded for `task_id`, returns the previously persisted
    /// [`JournalStep`] idempotently (avoiding duplicate LLM calls or side effects after crash).
    ///
    /// # Errors
    /// Returns [`BrokerError`] on storage or serialization failure.
    pub async fn record_step(
        &self,
        task_id: &str,
        step_key: &str,
        input_event_id: &str,
        kind: &str,
        result: Value,
    ) -> BrokerResult<JournalStep> {
        if task_id.trim().is_empty() || step_key.trim().is_empty() {
            return Err(BrokerError::InvalidArgument(
                "task_id and step_key must be non-empty".to_owned(),
            ));
        }

        if let Some(existing) = self.get_step(task_id, step_key).await? {
            return Ok(existing);
        }

        let stream = Self::stream_name(task_id);
        let mut cfg = StreamConfig::new("default", &stream);
        cfg.schemaless = true;
        let _ = self.broker.create_stream(cfg);

        let step = JournalStep {
            task_id: task_id.to_owned(),
            step_key: step_key.to_owned(),
            input_event_id: input_event_id.to_owned(),
            kind: kind.to_owned(),
            result,
            timestamp_ns: now_ns(),
        };
        let payload =
            serde_json::to_vec(&step).map_err(|e| BrokerError::InvalidArgument(e.to_string()))?;

        let env = CloudEventEnvelope {
            id: format!("{task_id}:{step_key}"),
            source: "chaski://journal".to_owned(),
            specversion: "1.0".to_owned(),
            event_type: format!("chaski.journal.{kind}"),
            datacontenttype: "application/json".to_owned(),
            partition_key: step_key.to_owned(),
            task_id: task_id.to_owned(),
            payload: payload.into(),
            ..CloudEventEnvelope::default()
        };
        self.broker.publish("default", &stream, env).await?;
        Ok(step)
    }

    /// Retrieves a previously recorded step by `(task_id, step_key)`.
    ///
    /// # Errors
    /// Returns [`BrokerError`] on storage failure.
    pub async fn get_step(
        &self,
        task_id: &str,
        step_key: &str,
    ) -> BrokerResult<Option<JournalStep>> {
        let steps = self.list_steps(task_id).await?;
        Ok(steps.into_iter().find(|s| s.step_key == step_key))
    }

    /// Looks up a cached step result by `(task_id, input_event_id)` (e.g. cached LLM output).
    ///
    /// # Errors
    /// Returns [`BrokerError`] on storage failure.
    pub async fn get_by_input_event(
        &self,
        task_id: &str,
        input_event_id: &str,
    ) -> BrokerResult<Option<JournalStep>> {
        let steps = self.list_steps(task_id).await?;
        Ok(steps
            .into_iter()
            .find(|s| !s.input_event_id.is_empty() && s.input_event_id == input_event_id))
    }

    /// Lists all recorded steps for `task_id` in chronological order.
    ///
    /// # Errors
    /// Returns [`BrokerError`] if the journal cannot be read. A step must not look new then.
    pub async fn list_steps(&self, task_id: &str) -> BrokerResult<Vec<JournalStep>> {
        let stream = Self::stream_name(task_id);
        let deliveries = match self
            .broker
            .read_all_events("default", &stream, usize::MAX)
            .await
        {
            Ok(deliveries) => deliveries,
            Err(BrokerError::StreamNotFound { .. }) => return Ok(Vec::new()),
            Err(err) => return Err(err),
        };
        let mut out = Vec::with_capacity(deliveries.len());
        for d in deliveries {
            if let Some(env) = d.event
                && let Ok(step) = serde_json::from_slice::<JournalStep>(&env.payload)
            {
                out.push(step);
            }
        }
        Ok(out)
    }
}
