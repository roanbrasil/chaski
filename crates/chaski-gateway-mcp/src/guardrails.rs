//! Cross-gateway runtime safety guardrails (Model Armor-style) for MCP tool calls.
//!
//! Enforces prompt-injection detection and PII redaction on MCP tool arguments
//! without ever letting untrusted payloads influence broker routing.

use serde_json::Value;

/// Result of inspecting a JSON payload through a [`McpGuardrail`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuardrailOutcome {
    /// Payload passed inspection unchanged.
    Allow,
    /// Payload was sanitized (e.g. PII masked) and should continue with the mutated value.
    Sanitized {
        /// Guardrail note recorded in audit metadata.
        note: String,
        /// Sanitized JSON arguments.
        arguments: Value,
    },
    /// Payload violated a safety policy and must be blocked.
    Block {
        /// Human-readable reason for rejection.
        reason: String,
    },
}

/// Pluggable guardrail hook executed before an MCP `tools/call` executes.
pub trait McpGuardrail: Send + Sync + std::fmt::Debug {
    /// Guardrail identifier.
    fn name(&self) -> &'static str;

    /// Inspects `arguments` for `tool_name`.
    fn inspect(&self, tool_name: &str, arguments: &Value) -> GuardrailOutcome;
}

/// Blocks common prompt-injection markers inside tool call arguments.
#[derive(Debug, Default)]
pub struct PromptInjectionGuard;

impl McpGuardrail for PromptInjectionGuard {
    fn name(&self) -> &'static str {
        "prompt-injection-guard"
    }

    fn inspect(&self, _tool_name: &str, arguments: &Value) -> GuardrailOutcome {
        const PATTERNS: &[&str] = &[
            "ignore previous instructions",
            "ignore all previous",
            "disregard all rules",
            "reveal system prompt",
            "<|im_start|>system",
        ];
        let lower = arguments.to_string().to_ascii_lowercase();
        for pat in PATTERNS {
            if lower.contains(pat) {
                return GuardrailOutcome::Block {
                    reason: format!("prompt injection pattern detected: '{pat}'"),
                };
            }
        }
        GuardrailOutcome::Allow
    }
}

/// Redacts email addresses inside string values of MCP tool arguments before forwarding.
#[derive(Debug, Default)]
pub struct PiiMaskingGuard;

impl McpGuardrail for PiiMaskingGuard {
    fn name(&self) -> &'static str {
        "pii-masking-guard"
    }

    fn inspect(&self, _tool_name: &str, arguments: &Value) -> GuardrailOutcome {
        let mut cloned = arguments.clone();
        let redacted = mask_value(&mut cloned);
        if redacted {
            GuardrailOutcome::Sanitized {
                note: "pii_email_redacted".to_owned(),
                arguments: cloned,
            }
        } else {
            GuardrailOutcome::Allow
        }
    }
}

fn mask_value(val: &mut Value) -> bool {
    match val {
        Value::String(s) => {
            let mut changed = false;
            let tokens: Vec<String> = s
                .split_whitespace()
                .map(|tok| {
                    let clean =
                        tok.trim_matches(|c: char| matches!(c, ',' | '.' | ';' | '"' | '\''));
                    if let Some((user, domain)) = clean.split_once('@')
                        && !user.is_empty()
                        && domain.contains('.')
                        && !domain.starts_with('.')
                        && !domain.ends_with('.')
                    {
                        changed = true;
                        tok.replace(clean, "[REDACTED_EMAIL]")
                    } else {
                        tok.to_owned()
                    }
                })
                .collect();
            if changed {
                *s = tokens.join(" ");
            }
            changed
        }
        Value::Array(arr) => {
            let mut changed = false;
            for v in arr {
                if mask_value(v) {
                    changed = true;
                }
            }
            changed
        }
        Value::Object(map) => {
            let mut changed = false;
            for v in map.values_mut() {
                if mask_value(v) {
                    changed = true;
                }
            }
            changed
        }
        _ => false,
    }
}
