//! Runnable Sample 3: Built-in AI Gateway with fallback chain, PII redaction,
//! prompt-injection guardrail, virtual key budget, and `_sys.audit.llm` audit log.
//!
//! Run with: `cargo run -p chaski-gateway-ai --example ai_gateway_demo`

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use chaski_core::Broker;
use chaski_gateway_ai::{
    AiGateway, CallContext, ChatCompletionRequest, ChatMessage, MockEchoProvider,
    PiiRedactionGuardrail, PromptInjectionGuardrail,
};
use tempfile::tempdir;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let broker = Broker::open(dir.path())?;
    let gw = AiGateway::new(Some(Arc::clone(&broker)));

    gw.register_provider(Arc::new(MockEchoProvider::failing(
        "openai-primary",
        vec!["agent-default".to_owned()],
    )))
    .await;
    gw.register_provider(Arc::new(MockEchoProvider::new(
        "ollama-local",
        vec!["agent-default".to_owned()],
    )))
    .await;
    gw.set_route(
        "agent-default",
        vec!["openai-primary".to_owned(), "ollama-local".to_owned()],
    )
    .await;
    gw.add_pre_guardrail(Arc::new(PromptInjectionGuardrail))
        .await;
    gw.add_pre_guardrail(Arc::new(PiiRedactionGuardrail)).await;

    let (key, _) = gw
        .create_virtual_key("support-agent", "default", 500_000, 60, vec![])
        .await?;
    println!("Issued virtual key: {key}");

    let resp = gw
        .chat_completion(
            CallContext {
                virtual_key: Some(key),
                task_id: "task-demo-42".to_owned(),
                ..Default::default()
            },
            ChatCompletionRequest {
                model: "agent-default".to_owned(),
                messages: vec![ChatMessage {
                    role: "user".to_owned(),
                    content: "Check refund status for customer alice@acme.com".to_owned(),
                }],
                temperature: Some(0.0),
                max_tokens: Some(128),
                stream: false,
                response_format: None,
            },
        )
        .await?;

    println!("Fallback reply: {}", resp.choices[0].message.content);
    println!(
        "Audit events in _sys.audit.llm: {}",
        broker
            .read_events("default", "_sys.audit.llm", 1, 10)
            .await?
            .len()
    );
    Ok(())
}
