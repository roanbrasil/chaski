//! Tests for [`InMemorySemanticCache`] integrated with [`AiGateway`].

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use chaski_gateway_ai::{
    AiGateway, CallContext, ChatCompletionRequest, ChatMessage, InMemorySemanticCache,
    MockEchoProvider,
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
