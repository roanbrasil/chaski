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
