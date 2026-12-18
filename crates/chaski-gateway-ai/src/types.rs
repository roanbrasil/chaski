//! OpenAI-compatible request/response models, pricing, virtual keys, and audit events.

use serde::{Deserialize, Serialize};

/// Single chat message in `OpenAI` format.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatMessage {
    /// Role: `"system"`, `"user"`, `"assistant"`, or `"tool"`.
    pub role: String,
    /// Message text content.
    pub content: String,
}

/// OpenAI-compatible `/v1/chat/completions` request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatCompletionRequest {
    /// Model name or Chaski routing alias.
    pub model: String,
    /// Conversation messages.
    pub messages: Vec<ChatMessage>,
    /// Optional sampling temperature (`0.0` enables exact-match cache).
    #[serde(default)]
    pub temperature: Option<f32>,
    /// Optional maximum output tokens.
    #[serde(default)]
    pub max_tokens: Option<u32>,
    /// Whether to return Server-Sent Events streaming chunks.
    #[serde(default)]
    pub stream: bool,
    /// Optional `OpenAI` `response_format` (e.g. `{"type":"json_object"}`).
    #[serde(default)]
    pub response_format: Option<serde_json::Value>,
}

/// Token usage breakdown returned by providers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    /// Prompt/input tokens.
    pub prompt_tokens: u64,
    /// Completion/output tokens.
    pub completion_tokens: u64,
    /// Total tokens.
    pub total_tokens: u64,
}

/// Single completion choice.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatChoice {
    /// 0-based choice index.
    pub index: u32,
    /// Assistant message.
    pub message: ChatMessage,
    /// Finish reason (`"stop"`, `"length"`, etc.).
    pub finish_reason: String,
}

/// OpenAI-compatible `/v1/chat/completions` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatCompletionResponse {
    /// Unique completion ID.
    pub id: String,
    /// Always `"chat.completion"`.
    pub object: String,
    /// Unix timestamp in seconds.
    pub created: u64,
    /// Model that produced the completion.
    pub model: String,
    /// Completion choices.
    pub choices: Vec<ChatChoice>,
    /// Token accounting.
    pub usage: Usage,
}

/// OpenAI-compatible `/v1/embeddings` request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmbeddingRequest {
    /// Embedding model name.
    pub model: String,
    /// Input text(s).
    pub input: Vec<String>,
}

/// Single embedding vector item.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmbeddingItem {
    /// Always `"embedding"`.
    pub object: String,
    /// 0-based index.
    pub index: u32,
    /// Embedding vector.
    pub embedding: Vec<f32>,
}

/// OpenAI-compatible `/v1/embeddings` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmbeddingResponse {
    /// Always `"list"`.
    pub object: String,
    /// Embedding vectors.
    pub data: Vec<EmbeddingItem>,
    /// Model used.
    pub model: String,
    /// Token usage.
    pub usage: Usage,
}

/// Per-million-token pricing in USD microdollars (`1 USD = 1_000_000 micros`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelPricing {
    /// Microdollars per 1M input tokens.
    pub input_per_1m_usd_micros: u64,
    /// Microdollars per 1M output tokens.
    pub output_per_1m_usd_micros: u64,
}

impl Default for ModelPricing {
    fn default() -> Self {
        Self {
            input_per_1m_usd_micros: 1_000_000,  // $1.00 / 1M input tokens
            output_per_1m_usd_micros: 3_000_000, // $3.00 / 1M output tokens
        }
    }
}

impl ModelPricing {
    /// Computes exact cost in USD microdollars for `usage`.
    #[must_use]
    pub fn cost_usd_micros(self, usage: Usage) -> u64 {
        let in_cost =
            u128::from(usage.prompt_tokens) * u128::from(self.input_per_1m_usd_micros) / 1_000_000;
        let out_cost = u128::from(usage.completion_tokens)
            * u128::from(self.output_per_1m_usd_micros)
            / 1_000_000;
        u64::try_from(in_cost + out_cost).unwrap_or(u64::MAX)
    }
}

/// Virtual key issued to an agent or team for AI Gateway access & budget governance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VirtualKeyRecord {
    /// SHA-256 hex digest of the raw `chk_...` key.
    pub key_hash: String,
    /// Safe display prefix (e.g. `"chk_1a2b3c4d"`).
    pub key_prefix: String,
    /// Owning agent or team identity.
    pub agent_id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Maximum USD spend in microdollars (`0` = unlimited).
    pub max_cost_usd_micros: u64,
    /// Cumulative settled spend in microdollars.
    pub spent_cost_usd_micros: u64,
    /// Currently reserved (in-flight) spend in microdollars (Reserve -> Settle saga).
    pub reserved_cost_usd_micros: u64,
    /// Requests-per-minute quota (`0` = unlimited).
    pub rpm_limit: u32,
    /// Allowed model aliases (empty = all models allowed).
    #[serde(default)]
    pub allowed_models: Vec<String>,
    /// Whether this key is active.
    pub active: bool,
}

/// Request context extracted from HTTP headers (`Authorization`, `X-Chaski-Task-Id`, `traceparent`).
#[derive(Debug, Clone, Default)]
pub struct CallContext {
    /// Optional raw virtual key (`chk_...`).
    pub virtual_key: Option<String>,
    /// Agent identity (derived from virtual key or header).
    pub agent_id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Associated task ID (`X-Chaski-Task-Id`).
    pub task_id: String,
    /// W3C `traceparent` for distributed tracing.
    pub traceparent: String,
    /// Priority lane (`X-Chaski-Priority`: `high`, `normal`, `low`).
    pub priority: crate::burst::PriorityLane,
}

/// Metadata event appended to `_sys.audit.llm` for every AI Gateway call.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LlmAuditEvent {
    /// Unique call ID.
    pub call_id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Calling agent identity.
    pub agent_id: String,
    /// Associated task ID.
    pub task_id: String,
    /// Requested model or alias.
    pub model: String,
    /// Model reported by the response, falling back to the requested name.
    #[serde(default)]
    pub served_model: String,
    /// Provider that served the request.
    pub provider: String,
    /// Latency in milliseconds.
    pub latency_ms: u64,
    /// Token usage.
    pub usage: Usage,
    /// Settled USD cost in microdollars.
    pub cost_usd_micros: u64,
    /// `true` if served from exact-match or semantic cache.
    pub cache_hit: bool,
    /// Guardrail annotations/decisions.
    pub guardrail_notes: Vec<String>,
    /// W3C traceparent.
    pub traceparent: String,
    /// Optional captured prompt/completion (OFF by default).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub captured_payload: Option<serde_json::Value>,
}
