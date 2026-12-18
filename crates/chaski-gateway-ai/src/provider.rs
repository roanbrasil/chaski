//! Pluggable [`LlmProvider`] trait and built-in adapters:
//! `OpenAI`-compatible (`OpenAI`, vLLM, `LiteLLM`), Anthropic Messages API, Ollama, and `MockEcho`.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use uuid::Uuid;

use crate::error::{GatewayError, GatewayResult};
use crate::types::{
    ChatChoice, ChatCompletionRequest, ChatCompletionResponse, ChatMessage, EmbeddingItem,
    EmbeddingRequest, EmbeddingResponse, Usage,
};

/// Pluggable LLM provider backend.
#[async_trait]
pub trait LlmProvider: Send + Sync {
    /// Unique provider name (e.g. `"openai"`, `"anthropic"`, `"ollama"`, `"vllm"`, `"mock"`).
    fn name(&self) -> &str;

    /// Models advertised by this provider.
    fn models(&self) -> Vec<String>;

    /// Executes a non-streaming chat completion.
    async fn chat_completion(
        &self,
        req: &ChatCompletionRequest,
    ) -> GatewayResult<ChatCompletionResponse>;

    /// Generates embeddings.
    async fn embeddings(&self, req: &EmbeddingRequest) -> GatewayResult<EmbeddingResponse>;
}

/// Adapter for any `OpenAI`-compatible HTTP endpoint (`OpenAI`, vLLM, Ollama `/v1`, `OpenRouter`).
#[derive(Debug, Clone)]
pub struct OpenAiCompatProvider {
    name: String,
    base_url: String,
    api_key: Option<String>,
    models: Vec<String>,
    client: reqwest::Client,
}

impl OpenAiCompatProvider {
    /// Creates a new [`OpenAiCompatProvider`].
    #[must_use]
    pub fn new(
        name: impl Into<String>,
        base_url: impl Into<String>,
        api_key: Option<String>,
        models: Vec<String>,
        timeout: Duration,
    ) -> Self {
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .unwrap_or_default();
        Self {
            name: name.into(),
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            api_key,
            models,
            client,
        }
    }
}

#[async_trait]
impl LlmProvider for OpenAiCompatProvider {
    fn name(&self) -> &str {
        &self.name
    }

    fn models(&self) -> Vec<String> {
        self.models.clone()
    }

    async fn chat_completion(
        &self,
        req: &ChatCompletionRequest,
    ) -> GatewayResult<ChatCompletionResponse> {
        let mut upstream_req = req.clone();
        upstream_req.stream = false;

        let mut builder = self
            .client
            .post(format!("{}/chat/completions", self.base_url))
            .json(&upstream_req);
        if let Some(key) = &self.api_key {
            builder = builder.bearer_auth(key);
        }

        let resp = builder
            .send()
            .await
            .map_err(|e| GatewayError::Upstream(e.to_string()))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(GatewayError::Upstream(format!("HTTP {status}: {text}")));
        }
        resp.json::<ChatCompletionResponse>()
            .await
            .map_err(|e| GatewayError::Upstream(e.to_string()))
    }

    async fn embeddings(&self, req: &EmbeddingRequest) -> GatewayResult<EmbeddingResponse> {
        let mut builder = self
            .client
            .post(format!("{}/embeddings", self.base_url))
            .json(req);
        if let Some(key) = &self.api_key {
            builder = builder.bearer_auth(key);
        }

        let resp = builder
            .send()
            .await
            .map_err(|e| GatewayError::Upstream(e.to_string()))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(GatewayError::Upstream(format!("HTTP {status}: {text}")));
        }
        resp.json::<EmbeddingResponse>()
            .await
            .map_err(|e| GatewayError::Upstream(e.to_string()))
    }
}

/// Adapter translating `OpenAI` chat requests to Anthropic's `/v1/messages` API.
#[derive(Debug, Clone)]
pub struct AnthropicProvider {
    name: String,
    base_url: String,
    api_key: String,
    models: Vec<String>,
    client: reqwest::Client,
}

impl AnthropicProvider {
    /// Creates a new [`AnthropicProvider`].
    #[must_use]
    pub fn new(
        name: impl Into<String>,
        base_url: impl Into<String>,
        api_key: impl Into<String>,
        models: Vec<String>,
        timeout: Duration,
    ) -> Self {
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .unwrap_or_default();
        Self {
            name: name.into(),
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            api_key: api_key.into(),
            models,
            client,
        }
    }
}

#[async_trait]
impl LlmProvider for AnthropicProvider {
    fn name(&self) -> &str {
        &self.name
    }

    fn models(&self) -> Vec<String> {
        self.models.clone()
    }

    async fn chat_completion(
        &self,
        req: &ChatCompletionRequest,
    ) -> GatewayResult<ChatCompletionResponse> {
        let system_prompt: String = req
            .messages
            .iter()
            .filter(|m| m.role == "system")
            .map(|m| m.content.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let messages: Vec<serde_json::Value> = req
            .messages
            .iter()
            .filter(|m| m.role != "system")
            .map(|m| serde_json::json!({ "role": m.role, "content": m.content }))
            .collect();

        let body = serde_json::json!({
            "model": req.model,
            "max_tokens": req.max_tokens.unwrap_or(1024),
            "system": system_prompt,
            "messages": messages,
        });

        let resp = self
            .client
            .post(format!("{}/v1/messages", self.base_url))
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", "2023-06-01")
            .json(&body)
            .send()
            .await
            .map_err(|e| GatewayError::Upstream(e.to_string()))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(GatewayError::Upstream(format!(
                "Anthropic HTTP {status}: {text}"
            )));
        }

        let val: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| GatewayError::Upstream(e.to_string()))?;

        let content = val["content"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|b| b["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("")
            })
            .unwrap_or_default();

        let prompt_tokens = val["usage"]["input_tokens"].as_u64().unwrap_or(0);
        let completion_tokens = val["usage"]["output_tokens"].as_u64().unwrap_or(0);

        Ok(ChatCompletionResponse {
            id: val["id"]
                .as_str()
                .map_or_else(|| format!("chatcmpl-{}", Uuid::now_v7()), ToOwned::to_owned),
            object: "chat.completion".to_owned(),
            created: unix_secs(),
            model: val["model"].as_str().unwrap_or(&req.model).to_owned(),
            choices: vec![ChatChoice {
                index: 0,
                message: ChatMessage {
                    role: "assistant".to_owned(),
                    content,
                },
                finish_reason: "stop".to_owned(),
            }],
            usage: Usage {
                prompt_tokens,
                completion_tokens,
                total_tokens: prompt_tokens.saturating_add(completion_tokens),
            },
        })
    }

    async fn embeddings(&self, _req: &EmbeddingRequest) -> GatewayResult<EmbeddingResponse> {
        Err(GatewayError::Upstream(
            "Anthropic provider does not expose native embeddings".to_owned(),
        ))
    }
}

/// Adapter for local Ollama servers (`/api/chat` and `/api/embed`) — air-gap ready.
#[derive(Debug, Clone)]
pub struct OllamaProvider {
    name: String,
    base_url: String,
    models: Vec<String>,
    client: reqwest::Client,
}

impl OllamaProvider {
    /// Creates a new [`OllamaProvider`] (default `http://127.0.0.1:11434`).
    #[must_use]
    pub fn new(
        name: impl Into<String>,
        base_url: impl Into<String>,
        models: Vec<String>,
        timeout: Duration,
    ) -> Self {
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .unwrap_or_default();
        Self {
            name: name.into(),
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            models,
            client,
        }
    }
}

#[async_trait]
impl LlmProvider for OllamaProvider {
    fn name(&self) -> &str {
        &self.name
    }

    fn models(&self) -> Vec<String> {
        self.models.clone()
    }

    async fn chat_completion(
        &self,
        req: &ChatCompletionRequest,
    ) -> GatewayResult<ChatCompletionResponse> {
        let body = serde_json::json!({
            "model": req.model,
            "messages": req.messages,
            "stream": false,
        });
        let resp = self
            .client
            .post(format!("{}/api/chat", self.base_url))
            .json(&body)
            .send()
            .await
            .map_err(|e| GatewayError::Upstream(e.to_string()))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(GatewayError::Upstream(format!(
                "Ollama HTTP {status}: {text}"
            )));
        }
        let val: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| GatewayError::Upstream(e.to_string()))?;
        let content = val["message"]["content"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let prompt_tokens = val["prompt_eval_count"].as_u64().unwrap_or(0);
        let completion_tokens = val["eval_count"].as_u64().unwrap_or(0);

        Ok(ChatCompletionResponse {
            id: format!("chatcmpl-{}", Uuid::now_v7()),
            object: "chat.completion".to_owned(),
            created: unix_secs(),
            model: val["model"].as_str().unwrap_or(&req.model).to_owned(),
            choices: vec![ChatChoice {
                index: 0,
                message: ChatMessage {
                    role: "assistant".to_owned(),
                    content,
                },
                finish_reason: "stop".to_owned(),
            }],
            usage: Usage {
                prompt_tokens,
                completion_tokens,
                total_tokens: prompt_tokens.saturating_add(completion_tokens),
            },
        })
    }

    async fn embeddings(&self, req: &EmbeddingRequest) -> GatewayResult<EmbeddingResponse> {
        let body = serde_json::json!({
            "model": req.model,
            "input": req.input,
        });
        let resp = self
            .client
            .post(format!("{}/api/embed", self.base_url))
            .json(&body)
            .send()
            .await
            .map_err(|e| GatewayError::Upstream(e.to_string()))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(GatewayError::Upstream(format!(
                "Ollama HTTP {status}: {text}"
            )));
        }
        let val: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| GatewayError::Upstream(e.to_string()))?;
        let data = val["embeddings"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .enumerate()
                    .map(|(idx, v)| EmbeddingItem {
                        object: "embedding".to_owned(),
                        index: u32::try_from(idx).unwrap_or(0),
                        embedding: v
                            .as_array()
                            .map(|nums| {
                                #[allow(clippy::cast_possible_truncation)]
                                nums.iter()
                                    .filter_map(|n| n.as_f64().map(|f| f as f32))
                                    .collect()
                            })
                            .unwrap_or_default(),
                    })
                    .collect()
            })
            .unwrap_or_default();

        Ok(EmbeddingResponse {
            object: "list".to_owned(),
            data,
            model: req.model.clone(),
            usage: Usage::default(),
        })
    }
}

/// Deterministic offline mock provider for air-gapped demos, CI tests, and playground exploration.
#[derive(Debug, Clone)]
pub struct MockEchoProvider {
    name: String,
    models: Vec<String>,
    fail_always: bool,
    malformed_json: bool,
}

impl MockEchoProvider {
    /// Creates a healthy deterministic [`MockEchoProvider`].
    #[must_use]
    pub fn new(name: impl Into<String>, models: Vec<String>) -> Self {
        Self {
            name: name.into(),
            models,
            fail_always: false,
            malformed_json: false,
        }
    }

    /// Creates a failing mock provider to test fallback chains and circuit breakers.
    #[must_use]
    pub fn failing(name: impl Into<String>, models: Vec<String>) -> Self {
        Self {
            name: name.into(),
            models,
            fail_always: true,
            malformed_json: false,
        }
    }

    /// Configures this mock provider to intentionally return malformed non-JSON text
    /// even when `response_format: json_object` is requested (for chaos/guardrail testing).
    #[must_use]
    pub const fn with_malformed_json(mut self) -> Self {
        self.malformed_json = true;
        self
    }
}

#[async_trait]
impl LlmProvider for MockEchoProvider {
    fn name(&self) -> &str {
        &self.name
    }

    fn models(&self) -> Vec<String> {
        self.models.clone()
    }

    async fn chat_completion(
        &self,
        req: &ChatCompletionRequest,
    ) -> GatewayResult<ChatCompletionResponse> {
        if self.fail_always {
            return Err(GatewayError::Upstream(format!(
                "simulated outage on provider '{}'",
                self.name
            )));
        }

        let last_user = req
            .messages
            .iter()
            .rev()
            .find(|m| m.role == "user")
            .map_or("", |m| m.content.as_str());

        let want_json = req
            .response_format
            .as_ref()
            .and_then(|v| v.get("type"))
            .and_then(|v| v.as_str())
            == Some("json_object");

        let reply = if want_json && !self.malformed_json {
            serde_json::json!({
                "provider": self.name,
                "model": req.model,
                "echo": last_user,
                "status": "ok"
            })
            .to_string()
        } else {
            format!("[chaski:{}] {last_user}", self.name)
        };

        let prompt_tokens = (last_user.len() as u64 / 4).max(8);
        let completion_tokens = (reply.len() as u64 / 4).max(6);

        Ok(ChatCompletionResponse {
            id: format!("chatcmpl-{}", Uuid::now_v7()),
            object: "chat.completion".to_owned(),
            created: unix_secs(),
            model: req.model.clone(),
            choices: vec![ChatChoice {
                index: 0,
                message: ChatMessage {
                    role: "assistant".to_owned(),
                    content: reply,
                },
                finish_reason: "stop".to_owned(),
            }],
            usage: Usage {
                prompt_tokens,
                completion_tokens,
                total_tokens: prompt_tokens + completion_tokens,
            },
        })
    }

    async fn embeddings(&self, req: &EmbeddingRequest) -> GatewayResult<EmbeddingResponse> {
        if self.fail_always {
            return Err(GatewayError::Upstream(format!(
                "simulated outage on provider '{}'",
                self.name
            )));
        }
        let data = req
            .input
            .iter()
            .enumerate()
            .map(|(i, text)| {
                let bucket = f32::from(u8::try_from(text.len() % 10).unwrap_or(0));
                EmbeddingItem {
                    object: "embedding".to_owned(),
                    index: u32::try_from(i).unwrap_or(0),
                    embedding: vec![bucket / 10.0, 0.25, 0.5, 0.75],
                }
            })
            .collect();
        Ok(EmbeddingResponse {
            object: "list".to_owned(),
            data,
            model: req.model.clone(),
            usage: Usage {
                prompt_tokens: 8,
                completion_tokens: 0,
                total_tokens: 8,
            },
        })
    }
}

fn unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
