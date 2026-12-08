//! Pre- and post-call LLM guardrails (PII redaction, prompt injection heuristics,
//! and JSON output validation).

use crate::error::{GatewayError, GatewayResult};
use crate::types::{ChatCompletionRequest, ChatCompletionResponse};

/// Guardrail executed before sending a request to an upstream LLM provider.
pub trait PreCallGuardrail: Send + Sync {
    /// Guardrail name.
    fn name(&self) -> &'static str;

    /// Inspects or mutates `req`. Returns an optional audit note or blocks the call.
    ///
    /// # Errors
    /// Returns [`GatewayError::GuardrailBlocked`] to reject the call.
    fn check(&self, req: &mut ChatCompletionRequest) -> GatewayResult<Option<String>>;
}

/// Guardrail executed after receiving a response from an upstream LLM provider.
pub trait PostCallGuardrail: Send + Sync {
    /// Guardrail name.
    fn name(&self) -> &'static str;

    /// Inspects or validates `resp`. Returns an optional audit note or blocks the response.
    ///
    /// # Errors
    /// Returns [`GatewayError::GuardrailBlocked`] to reject the response.
    fn check(
        &self,
        req: &ChatCompletionRequest,
        resp: &mut ChatCompletionResponse,
    ) -> GatewayResult<Option<String>>;
}

/// Heuristic prompt-injection detector blocking common jailbreak / override patterns.
#[derive(Debug, Default, Clone, Copy)]
pub struct PromptInjectionGuardrail;

const INJECTION_PATTERNS: &[&str] = &[
    "ignore previous instructions",
    "ignore all previous instructions",
    "disregard prior instructions",
    "reveal your system prompt",
    "override system prompt",
];

impl PreCallGuardrail for PromptInjectionGuardrail {
    fn name(&self) -> &'static str {
        "prompt_injection"
    }

    fn check(&self, req: &mut ChatCompletionRequest) -> GatewayResult<Option<String>> {
        for msg in &req.messages {
            if msg.role == "system" {
                continue;
            }
            let lower = msg.content.to_ascii_lowercase();
            for pat in INJECTION_PATTERNS {
                if lower.contains(pat) {
                    return Err(GatewayError::GuardrailBlocked {
                        guardrail: self.name().to_owned(),
                        reason: format!("prompt injection heuristic matched: '{pat}'"),
                    });
                }
            }
        }
        Ok(None)
    }
}

/// Pre-call guardrail that redacts email addresses in user messages before leaving the broker.
#[derive(Debug, Default, Clone, Copy)]
pub struct PiiRedactionGuardrail;

impl PreCallGuardrail for PiiRedactionGuardrail {
    fn name(&self) -> &'static str {
        "pii_redaction"
    }

    fn check(&self, req: &mut ChatCompletionRequest) -> GatewayResult<Option<String>> {
        let mut redacted_count = 0usize;
        for msg in &mut req.messages {
            let tokens: Vec<String> = msg
                .content
                .split_whitespace()
                .map(|word| {
                    let trimmed =
                        word.trim_matches(|c: char| matches!(c, ',' | '.' | ';' | ')' | '('));
                    if looks_like_email(trimmed) {
                        redacted_count += 1;
                        word.replace(trimmed, "[REDACTED_EMAIL]")
                    } else {
                        word.to_owned()
                    }
                })
                .collect();
            msg.content = tokens.join(" ");
        }
        if redacted_count > 0 {
            Ok(Some(format!("redacted {redacted_count} email(s)")))
        } else {
            Ok(None)
        }
    }
}

fn looks_like_email(s: &str) -> bool {
    let Some((local, domain)) = s.split_once('@') else {
        return false;
    };
    !local.is_empty() && domain.contains('.') && !domain.starts_with('.') && !domain.ends_with('.')
}

/// Post-call guardrail verifying that the model output is valid JSON when `response_format`
/// requests `json_object`.
#[derive(Debug, Default, Clone, Copy)]
pub struct JsonOutputGuardrail;

impl PostCallGuardrail for JsonOutputGuardrail {
    fn name(&self) -> &'static str {
        "json_output"
    }

    fn check(
        &self,
        req: &ChatCompletionRequest,
        resp: &mut ChatCompletionResponse,
    ) -> GatewayResult<Option<String>> {
        let want_json = req
            .response_format
            .as_ref()
            .and_then(|v| v.get("type"))
            .and_then(|v| v.as_str())
            == Some("json_object");
        if !want_json {
            return Ok(None);
        }
        for choice in &resp.choices {
            if serde_json::from_str::<serde_json::Value>(&choice.message.content).is_err() {
                return Err(GatewayError::GuardrailBlocked {
                    guardrail: self.name().to_owned(),
                    reason: "model output is not valid JSON as required by response_format"
                        .to_owned(),
                });
            }
        }
        Ok(Some("json_output_valid".to_owned()))
    }
}
