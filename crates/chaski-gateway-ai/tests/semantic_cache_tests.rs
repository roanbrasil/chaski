//! Tests for [`InMemorySemanticCache`] integrated with [`AiGateway`].

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chaski_gateway_ai::{
    AiGateway, CallContext, ChatCompletionRequest, ChatCompletionResponse, ChatMessage,
    EmbeddingRequest, EmbeddingResponse, GatewayResult, InMemorySemanticCache, LlmProvider,
    MockEchoProvider, SemanticCache,
};

fn req(prompt: &str) -> ChatCompletionRequest {
    ChatCompletionRequest {
        model: "chaski-echo".to_owned(),
        messages: vec![ChatMessage {
            role: "user".to_owned(),
            content: prompt.to_owned(),
        }],
        temperature: Some(0.2), // non-zero so exact cache is bypassed and semantic cache is exercised
        max_tokens: None,
        stream: false,
        response_format: None,
    }
}

#[tokio::test]
async fn semantic_cache_hits_on_paraphrased_prompt_and_misses_on_unrelated() {
    let gw = AiGateway::new(None);
    gw.register_provider(Arc::new(MockEchoProvider::new(
        "echo",
        vec!["chaski-echo".to_owned()],
    )))
    .await;
    let cache = Arc::new(InMemorySemanticCache::new(
        0.75,
        Duration::from_secs(60),
        64,
    ));
    gw.set_semantic_cache(cache.clone()).await;

    // 1. First call populates semantic cache (miss)
    let first = gw
        .chat_completion(
            CallContext::default(),
            req("How do I issue a refund for a duplicate invoice charge?"),
        )
        .await
        .unwrap();
    assert_eq!(cache.stats().await.entries, 1);
    assert_eq!(cache.stats().await.hits, 0);

    // 2. Semantically near-identical phrasing hits semantic cache -> returns exact cached response ID!
    let second = gw
        .chat_completion(
            CallContext::default(),
            req("How do I issue a refund for a duplicate invoice charge please?"),
        )
        .await
        .unwrap();
    assert_eq!(second.id, first.id);
    assert_eq!(cache.stats().await.hits, 1);

    // 3. Unrelated prompt misses semantic cache -> fresh response ID
    let third = gw
        .chat_completion(
            CallContext::default(),
            req("Restart the Kubernetes ingress controller cluster"),
        )
        .await
        .unwrap();
    assert_ne!(third.id, first.id);
    assert_eq!(cache.stats().await.entries, 2);
}

#[tokio::test]
async fn cache_scope_fences_keys_history_options_and_policy() {
    let gw = AiGateway::new(None);
    gw.register_provider(Arc::new(MockEchoProvider::new(
        "echo",
        vec!["chaski-echo".into()],
    )))
    .await;
    gw.set_semantic_cache(Arc::new(InMemorySemanticCache::default()))
        .await;
    let mut ids = std::collections::HashSet::new();
    for temp in [0.0, 0.2] {
        for ns in ["blue", "blue", "green"] {
            let (token, _) = gw
                .create_virtual_key("support", ns, 0, 0, vec![])
                .await
                .unwrap();
            let mut ctx = CallContext {
                virtual_key: Some(token),
                ..Default::default()
            };
            let mut input = req("which invoices are due?");
            input.temperature = Some(temp);
            for step in 0..6 {
                match step {
                    1 => ctx.task_id = "task2".into(),
                    2 => input.max_tokens = Some(200),
                    3 => input.messages.insert(
                        0,
                        ChatMessage {
                            role: "system".into(),
                            content: "Answer in French".into(),
                        },
                    ),
                    4 => gw.invalidate_responses(),
                    5 => input.stream = true,
                    _ => (),
                }
                let response = gw
                    .chat_completion(ctx.clone(), input.clone())
                    .await
                    .unwrap();
                assert!(ids.insert(response.id.clone()));
                assert_eq!(
                    gw.chat_completion(ctx.clone(), input.clone())
                        .await
                        .unwrap()
                        .id,
                    response.id
                );
            }
        }
    }
}

#[tokio::test]
async fn changed_revision_during_inference_and_unavailable_source_bypass_fills() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let gw = AiGateway::new(None);
    gw.register_provider(Arc::new(MockEchoProvider::new(
        "echo",
        vec!["chaski-echo".into()],
    )))
    .await;
    let cache = Arc::new(InMemorySemanticCache::default());
    gw.set_semantic_cache(cache.clone()).await;
    let reads = AtomicUsize::new(0);
    gw.set_revision_source(Arc::new(move |_| {
        Some(reads.fetch_add(1, Ordering::Relaxed).to_string())
    }))
    .await;
    let mut input = req("rank nearby hotels");
    input.temperature = Some(0.0);
    gw.chat_completion(CallContext::default(), input.clone())
        .await
        .unwrap();
    assert_eq!(cache.stats().await.entries, 0);
    gw.set_revision_source(Arc::new(|_| None)).await;
    for _ in 0..2 {
        gw.chat_completion(CallContext::default(), input.clone())
            .await
            .unwrap();
    }
    assert_eq!(cache.stats().await.entries, 0);
    assert_eq!(gw.stats().await.cache_hits, 0);
}

#[tokio::test]
async fn numeric_ids_and_negation_do_not_collide_even_with_identical_embeddings() {
    let gw = AiGateway::new(None);
    gw.register_provider(Arc::new(MockEchoProvider::new(
        "echo",
        vec!["chaski-echo".into()],
    )))
    .await;
    gw.set_semantic_cache(Arc::new(InMemorySemanticCache::with_embedder(
        0.8,
        Duration::from_secs(60),
        16,
        Arc::new(|_| vec![1.0]),
    )))
    .await;
    let mut ids = std::collections::HashSet::new();
    for text in [
        "hotel closed",
        "hotel not closed",
        "hotel 123 closed",
        "hotel 124 closed",
    ] {
        assert!(
            ids.insert(
                gw.chat_completion(CallContext::default(), req(text))
                    .await
                    .unwrap()
                    .id
            )
        );
    }
}

#[tokio::test]
async fn expired_entries_and_non_user_turns_cannot_hit() {
    let gw = AiGateway::new(None);
    gw.register_provider(Arc::new(MockEchoProvider::new(
        "echo",
        vec!["chaski-echo".into()],
    )))
    .await;
    gw.set_semantic_cache(Arc::new(InMemorySemanticCache::new(0.2, Duration::ZERO, 2)))
        .await;
    let ask = || gw.chat_completion(CallContext::default(), req("hotel location"));
    assert_ne!(ask().await.unwrap().id, ask().await.unwrap().id);
    let cache = Arc::new(InMemorySemanticCache::default());
    gw.set_semantic_cache(cache.clone()).await;
    let mut system = req("hotel location");
    system.messages[0].role = "system".into();
    gw.chat_completion(CallContext::default(), system)
        .await
        .unwrap();
    assert_eq!(cache.stats().await.entries, 0);
}

/// Answers only when the test lets it, so that knowledge can change during a call.
#[derive(Debug, Default)]
struct SlowProvider {
    called: tokio::sync::Notify,
    answer: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl LlmProvider for SlowProvider {
    fn name(&self) -> &'static str {
        "slow"
    }
    fn models(&self) -> Vec<String> {
        vec!["chaski-echo".into()]
    }
    async fn chat_completion(
        &self,
        req: &ChatCompletionRequest,
    ) -> GatewayResult<ChatCompletionResponse> {
        self.called.notify_one();
        self.answer.notified().await;
        MockEchoProvider::new("echo", self.models())
            .chat_completion(req)
            .await
    }
    async fn embeddings(&self, req: &EmbeddingRequest) -> GatewayResult<EmbeddingResponse> {
        MockEchoProvider::new("echo", self.models())
            .embeddings(req)
            .await
    }
}

#[tokio::test]
async fn a_write_during_inference_is_never_hidden_and_stale_answers_are_counted() {
    // Zero goes to the exact cache, the other temperature only to the approximate one.
    for temperature in [0.0, 0.2] {
        let gw = Arc::new(AiGateway::new(None));
        let provider = Arc::new(SlowProvider::default());
        gw.register_provider(provider.clone()).await;
        gw.set_semantic_cache(Arc::new(InMemorySemanticCache::default()))
            .await;
        let revision = Arc::new(AtomicU64::new(0));
        let source = Arc::clone(&revision);
        gw.set_revision_source(Arc::new(move |_| {
            Some(source.load(Ordering::SeqCst).to_string())
        }))
        .await;
        let ask = || {
            let (gw, mut input) = (Arc::clone(&gw), req("rank nearby hotels"));
            input.temperature = Some(temperature);
            tokio::spawn(async move {
                let answer = gw.chat_completion(CallContext::default(), input).await;
                answer.unwrap().id
            })
        };
        let counts = || async {
            let s = gw.stats().await;
            (
                s.cache_hits,
                s.cache_misses,
                s.cache_stale,
                s.cache_fills_refused,
            )
        };

        // The fact is written after the model was asked.
        let first = ask();
        provider.called.notified().await;
        revision.fetch_add(1, Ordering::SeqCst);
        provider.answer.notify_one();
        let first = first.await.unwrap();
        assert_eq!(counts().await, (0, 1, 0, 1));

        // The answer was not kept, so the model is asked again.
        provider.answer.notify_one();
        let second = ask().await.unwrap();
        assert_ne!(first, second);
        assert_eq!(ask().await.unwrap(), second);
        assert_eq!(counts().await, (1, 2, 0, 1));

        // The kept answer is found, but it is from before the next write.
        revision.fetch_add(1, Ordering::SeqCst);
        provider.answer.notify_one();
        let third = ask().await.unwrap();
        assert_ne!(second, third);
        assert_eq!(ask().await.unwrap(), third);
        assert_eq!(counts().await, (2, 2, 1, 1));

        // So does a change of policy.
        gw.invalidate_responses();
        provider.answer.notify_one();
        assert_ne!(ask().await.unwrap(), third);
        assert_eq!(counts().await, (2, 2, 2, 1));
    }
}

/// A plugin written before versions existed.
struct ScopedOnly(InMemorySemanticCache);

#[async_trait::async_trait]
impl SemanticCache for ScopedOnly {
    async fn lookup(&self, req: &ChatCompletionRequest) -> Option<ChatCompletionResponse> {
        self.0.lookup(req).await
    }
    async fn store(&self, req: &ChatCompletionRequest, resp: &ChatCompletionResponse) {
        self.0.store(req, resp).await;
    }
    async fn lookup_scoped(
        &self,
        scope: &str,
        req: &ChatCompletionRequest,
    ) -> Option<ChatCompletionResponse> {
        self.0.lookup_scoped(scope, req).await
    }
    async fn store_scoped(
        &self,
        scope: &str,
        req: &ChatCompletionRequest,
        resp: &ChatCompletionResponse,
    ) {
        self.0.store_scoped(scope, req, resp).await;
    }
}

#[tokio::test]
async fn a_plugin_without_versions_never_serves_an_outdated_answer() {
    let gw = AiGateway::new(None);
    gw.register_provider(Arc::new(MockEchoProvider::new(
        "echo",
        vec!["chaski-echo".into()],
    )))
    .await;
    gw.set_semantic_cache(Arc::new(ScopedOnly(InMemorySemanticCache::default())))
        .await;
    let ask = || gw.chat_completion(CallContext::default(), req("rank nearby hotels"));
    let first = ask().await.unwrap().id;
    assert_eq!(ask().await.unwrap().id, first);
    gw.invalidate_responses();
    assert_ne!(ask().await.unwrap().id, first);
    let stats = gw.stats().await;
    // Such a plugin cannot tell an outdated answer from a missing one.
    assert_eq!(
        (stats.cache_hits, stats.cache_misses, stats.cache_stale),
        (1, 2, 0)
    );
}
