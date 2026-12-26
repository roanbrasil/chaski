//! Built-in OpenAI-compatible AI Gateway for Chaski.

pub mod burst;
pub mod error;
pub mod gateway;
pub mod guardrails;
pub mod provider;
pub mod semantic_cache;
pub mod semantic_invalidation;
pub mod types;

pub use burst::{PriorityLane, TokenBurnSnapshot, TokenStormConfig, TokenStormLimiter};
pub use error::{GatewayError, GatewayResult};
pub use gateway::{AiGateway, CacheLookup, GatewayStats, ProviderHealth, SemanticCache};
pub use guardrails::{
    JsonOutputGuardrail, PiiRedactionGuardrail, PostCallGuardrail, PreCallGuardrail,
    PromptInjectionGuardrail,
};
pub use provider::{
    AnthropicProvider, LlmProvider, MockEchoProvider, OllamaProvider, OpenAiCompatProvider,
};
pub use semantic_cache::{
    CacheEmbedderFn, DEFAULT_CACHE_VECTOR_DIM, InMemorySemanticCache, SemanticCacheStats,
};
pub use semantic_invalidation::{
    DecisionEvidenceRecord, EventDrivenSemanticCache, GeoBoundingBox, GeoRadiusScope,
    GroundedCacheEntry, InvalidationReport, KnowledgeChangeEvent, KnowledgeChangeKind,
    LookupOptions, SemanticInvalidationStats,
};
pub use types::{
    CallContext, ChatChoice, ChatCompletionRequest, ChatCompletionResponse, ChatMessage,
    EmbeddingItem, EmbeddingRequest, EmbeddingResponse, LlmAuditEvent, ModelPricing, Usage,
    VirtualKeyRecord,
};
