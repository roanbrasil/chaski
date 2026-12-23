//! Policy-as-Code Least-Privilege Tool Sandboxing & Auto-HITL Escalation (`#151`).
//!
//! Declarative per-agent policy engine governing MCP tool invocations, stream access,
//! parameter predicates, sliding-window rate limits, and automatic Action-Bound HITL
//! escalation when risk or cost thresholds are exceeded.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use chaski_core::now_ns;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Mutex, RwLock};

use crate::rbac::matches_glob;
use crate::replicated::Edit;
use crate::store::SecurityStore;

pub(crate) const STORE_KEY_POLICIES: &str = "sandbox.policies";

/// Comparison operator for a [`ParamPredicate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PredicateOp {
    /// Exact equality.
    Eq,
    /// Inequality.
    Ne,
    /// Numeric strictly greater than (`>`).
    Gt,
    /// Numeric greater than or equal (`>=`).
    Gte,
    /// Numeric strictly less than (`<`).
    Lt,
    /// Numeric less than or equal (`<=`).
    Lte,
    /// String substring containment.
    Contains,
    /// String prefix match.
    Prefix,
}

/// Action triggered when a [`ParamPredicate`] matches a tool call's arguments.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PredicateAction {
    /// Hard-block the tool invocation (`403 Forbidden`).
    #[default]
    Deny,
    /// Automatically escalate to Action-Bound HITL approval (`202 Accepted`).
    EscalateHitl,
}

/// Declarative predicate evaluated against a dot-path in a tool call's JSON `arguments`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParamPredicate {
    /// Dot-separated argument path (e.g. `"amount_usd"` or `"target.env"`).
    pub field: String,
    /// Comparison operator.
    pub op: PredicateOp,
    /// Threshold or expected JSON value.
    pub value: Value,
    /// Enforcement action when predicate matches (defaults to `deny`).
    #[serde(default)]
    pub action: PredicateAction,
    /// Optional human-readable reason.
    #[serde(default)]
    pub reason: String,
}

/// Declarative Least-Privilege Tool Sandbox Policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolSandboxPolicy {
    /// Unique policy identifier.
    pub id: String,
    /// Glob pattern matching `agent_id` (e.g. `"agent:billing-*"` or `"*"`).
    pub agent_pattern: String,
    /// Optional allowlist of MCP tool name globs (empty = allow any non-denied tool).
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    /// Denylist of MCP tool name globs (always overrides `allowed_tools`).
    #[serde(default)]
    pub denied_tools: Vec<String>,
    /// Optional allowlist of stream name globs when a tool targets a stream.
    #[serde(default)]
    pub allowed_streams: Vec<String>,
    /// Tool name globs that always trigger Auto-HITL approval escalation.
    #[serde(default)]
    pub hitl_risk_tools: Vec<String>,
    /// Optional cost threshold in USD that triggers Auto-HITL escalation.
    #[serde(default)]
    pub hitl_cost_threshold_usd: Option<f64>,
    /// Optional per-minute rate cap per `(agent_id, tool_name)`.
    #[serde(default)]
    pub max_calls_per_minute: Option<u32>,
    /// Parameter predicates evaluated against tool `arguments`.
    #[serde(default)]
    pub param_predicates: Vec<ParamPredicate>,
}

/// Tool call evaluation request.
#[derive(Debug, Clone, Deserialize)]
pub struct ToolEvaluationRequest {
    /// Invoking agent ID.
    pub agent_id: String,
    /// MCP tool name.
    pub tool_name: String,
    /// JSON arguments passed to the tool.
    #[serde(default)]
    pub arguments: Value,
    /// Optional stream targeted by the tool.
    #[serde(default)]
    pub stream: Option<String>,
    /// Optional estimated cost in USD.
    #[serde(default)]
    pub estimated_cost_usd: Option<f64>,
}

/// Decision returned by [`ToolSandboxEngine::evaluate`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum ToolDecision {
    /// Tool call is permitted.
    Allow,
    /// Tool call is denied by least-privilege sandbox policy.
    Deny {
        /// Matching policy ID.
        policy_id: String,
        /// Denial reason.
        reason: String,
    },
    /// Tool call exceeds risk/cost threshold and requires Action-Bound HITL approval.
    EscalateHitl {
        /// Matching policy ID.
        policy_id: String,
        /// Escalation reason.
        reason: String,
        /// Risk classification (`"high"` / `"critical"`).
        risk_level: String,
    },
}

type CallWindowMap = HashMap<(String, String), VecDeque<i64>>;

/// Policy-as-Code Least-Privilege Tool Sandbox Engine.
#[derive(Debug, Default)]
pub struct ToolSandboxEngine {
    policies: Arc<RwLock<HashMap<String, ToolSandboxPolicy>>>,
    /// Held during a change. Readers are not blocked while a cluster agrees on it.
    changing: Arc<Mutex<()>>,
    call_windows: Arc<RwLock<CallWindowMap>>,
    store: Option<Arc<SecurityStore>>,
}

const ONE_MINUTE_NS: i64 = 60_000_000_000;

impl ToolSandboxEngine {
    /// Creates a new empty [`ToolSandboxEngine`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a durable [`ToolSandboxEngine`] backed by `store`, restoring all policies on boot.
    ///
    /// # Errors
    /// Returns an error if saved policies exist but cannot be read.
    pub fn with_store(store: Arc<SecurityStore>) -> Result<Self, String> {
        let policies = store
            .load::<HashMap<String, ToolSandboxPolicy>>(STORE_KEY_POLICIES)?
            .unwrap_or_default();
        Ok(Self {
            policies: Arc::new(RwLock::new(policies)),
            changing: Arc::default(),
            call_windows: Arc::new(RwLock::new(HashMap::new())),
            store: Some(store),
        })
    }

    /// Loads the saved policies again.
    pub(crate) async fn reload(&self) -> Result<(), String> {
        if let Some(policies) = self
            .store
            .as_ref()
            .map_or(Ok(None), |store| store.load(STORE_KEY_POLICIES))?
        {
            *self.policies.write().await = policies;
        }
        Ok(())
    }

    async fn save(
        &self,
        edit: Edit<'_>,
        policies: HashMap<String, ToolSandboxPolicy>,
    ) -> Result<(), String> {
        if !edit.save(&policies).await? {
            *self.policies.write().await = policies;
        }
        Ok(())
    }

    /// Inserts or updates a [`ToolSandboxPolicy`].
    ///
    /// # Errors
    /// Returns an error if the policy cannot be persisted. The active set is unchanged.
    pub async fn upsert_policy(
        &self,
        policy: ToolSandboxPolicy,
    ) -> Result<ToolSandboxPolicy, String> {
        let _changing = self.changing.lock().await;
        let edit = Edit::begin(self.store.as_ref(), STORE_KEY_POLICIES).await?;
        let mut next = self.policies.read().await.clone();
        next.insert(policy.id.clone(), policy.clone());
        self.save(edit, next).await?;
        Ok(policy)
    }

    /// Deletes a policy by ID.
    ///
    /// # Errors
    /// Returns an error if the deletion cannot be persisted.
    pub async fn delete_policy(&self, id: &str) -> Result<bool, String> {
        let _changing = self.changing.lock().await;
        let edit = Edit::begin(self.store.as_ref(), STORE_KEY_POLICIES).await?;
        let mut next = self.policies.read().await.clone();
        if next.remove(id).is_none() {
            return Ok(false);
        }
        self.save(edit, next).await?;
        Ok(true)
    }

    /// Lists all configured tool sandbox policies sorted by ID.
    pub async fn list_policies(&self) -> Vec<ToolSandboxPolicy> {
        let mut items: Vec<ToolSandboxPolicy> =
            self.policies.read().await.values().cloned().collect();
        items.sort_by(|a, b| a.id.cmp(&b.id));
        items
    }

    /// Evaluates a tool invocation against all matching policies.
    ///
    /// Precedence: `Deny` > `EscalateHitl` > `Allow`.
    pub async fn evaluate(&self, req: &ToolEvaluationRequest) -> ToolDecision {
        self.evaluate_at(req, now_ns()).await
    }

    /// Evaluates a tool invocation at an explicit timestamp (useful for deterministic tests).
    #[allow(clippy::too_many_lines)]
    pub async fn evaluate_at(&self, req: &ToolEvaluationRequest, current_ns: i64) -> ToolDecision {
        let matching: Vec<ToolSandboxPolicy> = self
            .policies
            .read()
            .await
            .values()
            // A caller without an identity could be any agent, so every policy applies to it.
            .filter(|p| req.agent_id.is_empty() || matches_glob(&p.agent_pattern, &req.agent_id))
            .cloned()
            .collect();

        if matching.is_empty() {
            return ToolDecision::Allow;
        }

        let mut escalation: Option<ToolDecision> = None;

        for policy in &matching {
            // 1. Explicit tool deny list (highest priority)
            if policy
                .denied_tools
                .iter()
                .any(|pat| matches_glob(pat, &req.tool_name))
            {
                return ToolDecision::Deny {
                    policy_id: policy.id.clone(),
                    reason: format!(
                        "tool '{}' is denied for agent '{}'",
                        req.tool_name, req.agent_id
                    ),
                };
            }

            // 2. Tool allowlist (if non-empty, tool must match at least one pattern)
            if !policy.allowed_tools.is_empty()
                && !policy
                    .allowed_tools
                    .iter()
                    .any(|pat| matches_glob(pat, &req.tool_name))
            {
                return ToolDecision::Deny {
                    policy_id: policy.id.clone(),
                    reason: format!(
                        "tool '{}' is not in allowed_tools for agent '{}'",
                        req.tool_name, req.agent_id
                    ),
                };
            }

            // 3. Stream allowlist (if non-empty and stream is targeted)
            let stream_name = req
                .stream
                .as_deref()
                .or_else(|| req.arguments.get("stream").and_then(Value::as_str));
            if !policy.allowed_streams.is_empty()
                && let Some(stream) = stream_name
                && !policy
                    .allowed_streams
                    .iter()
                    .any(|pat| matches_glob(pat, stream))
            {
                return ToolDecision::Deny {
                    policy_id: policy.id.clone(),
                    reason: format!(
                        "stream '{stream}' is outside allowed_streams for agent '{}'",
                        req.agent_id
                    ),
                };
            }

            // 4. Parameter predicates (Deny returns immediately; EscalateHitl recorded)
            for pred in &policy.param_predicates {
                if let Some(arg_val) = get_json_path(&req.arguments, &pred.field)
                    && predicate_matches(arg_val, pred.op, &pred.value)
                {
                    let reason = if pred.reason.is_empty() {
                        format!(
                            "parameter '{}' matched {:?} {}",
                            pred.field, pred.op, pred.value
                        )
                    } else {
                        pred.reason.clone()
                    };
                    match pred.action {
                        PredicateAction::Deny => {
                            return ToolDecision::Deny {
                                policy_id: policy.id.clone(),
                                reason,
                            };
                        }
                        PredicateAction::EscalateHitl => {
                            escalation = Some(ToolDecision::EscalateHitl {
                                policy_id: policy.id.clone(),
                                reason,
                                risk_level: "high".to_owned(),
                            });
                        }
                    }
                }
            }

            // 5. High-risk tool Auto-HITL escalation
            if policy
                .hitl_risk_tools
                .iter()
                .any(|pat| matches_glob(pat, &req.tool_name))
            {
                escalation = Some(ToolDecision::EscalateHitl {
                    policy_id: policy.id.clone(),
                    reason: format!(
                        "tool '{}' requires Action-Bound HITL approval",
                        req.tool_name
                    ),
                    risk_level: "high".to_owned(),
                });
            }

            // 6. Cost threshold Auto-HITL escalation
            let cost = req.estimated_cost_usd.or_else(|| {
                req.arguments
                    .get("estimated_cost_usd")
                    .or_else(|| req.arguments.get("amount_usd"))
                    .and_then(Value::as_f64)
            });
            if let (Some(threshold), Some(actual_cost)) = (policy.hitl_cost_threshold_usd, cost)
                && actual_cost >= threshold
            {
                escalation = Some(ToolDecision::EscalateHitl {
                    policy_id: policy.id.clone(),
                    reason: format!(
                        "estimated cost ${actual_cost:.2} exceeds HITL threshold ${threshold:.2}"
                    ),
                    risk_level: "critical".to_owned(),
                });
            }

            // 7. Sliding-window per-minute rate cap
            if let Some(cap) = policy.max_calls_per_minute {
                let mut windows = self.call_windows.write().await;
                let queue = windows
                    .entry((req.agent_id.clone(), req.tool_name.clone()))
                    .or_default();
                let cutoff = current_ns.saturating_sub(ONE_MINUTE_NS);
                while queue.front().is_some_and(|&ts| ts < cutoff) {
                    queue.pop_front();
                }
                if queue.len() >= cap as usize {
                    return ToolDecision::Deny {
                        policy_id: policy.id.clone(),
                        reason: format!(
                            "rate cap exceeded: {} calls/min limit for tool '{}'",
                            cap, req.tool_name
                        ),
                    };
                }
                queue.push_back(current_ns);
            }
        }

        escalation.unwrap_or(ToolDecision::Allow)
    }
}

fn get_json_path<'a>(root: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = root;
    for part in path.split('.') {
        cur = cur.get(part)?;
    }
    Some(cur)
}

fn predicate_matches(actual: &Value, op: PredicateOp, expected: &Value) -> bool {
    match op {
        PredicateOp::Eq => actual == expected,
        PredicateOp::Ne => actual != expected,
        PredicateOp::Gt => actual
            .as_f64()
            .zip(expected.as_f64())
            .is_some_and(|(a, b)| a > b),
        PredicateOp::Gte => actual
            .as_f64()
            .zip(expected.as_f64())
            .is_some_and(|(a, b)| a >= b),
        PredicateOp::Lt => actual
            .as_f64()
            .zip(expected.as_f64())
            .is_some_and(|(a, b)| a < b),
        PredicateOp::Lte => actual
            .as_f64()
            .zip(expected.as_f64())
            .is_some_and(|(a, b)| a <= b),
        PredicateOp::Contains => actual
            .as_str()
            .zip(expected.as_str())
            .is_some_and(|(a, b)| a.contains(b)),
        PredicateOp::Prefix => actual
            .as_str()
            .zip(expected.as_str())
            .is_some_and(|(a, b)| a.starts_with(b)),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn sandbox_enforces_allow_deny_predicates_hitl_and_rate_cap() {
        let engine = ToolSandboxEngine::new();
        engine
            .upsert_policy(ToolSandboxPolicy {
                id: "billing-least-priv".to_owned(),
                agent_pattern: "agent:billing-*".to_owned(),
                allowed_tools: vec!["chaski.*".to_owned(), "payments.*".to_owned()],
                denied_tools: vec!["chaski.delete_*".to_owned()],
                allowed_streams: vec!["billing.*".to_owned()],
                hitl_risk_tools: vec!["payments.wire_transfer".to_owned()],
                hitl_cost_threshold_usd: Some(500.0),
                max_calls_per_minute: Some(2),
                param_predicates: vec![ParamPredicate {
                    field: "env".to_owned(),
                    op: PredicateOp::Eq,
                    value: json!("prod-root"),
                    action: PredicateAction::Deny,
                    reason: "prod-root access forbidden".to_owned(),
                }],
            })
            .await
            .unwrap();

        // 1. Allowed tool within stream & cost caps
        let ok = engine
            .evaluate_at(
                &ToolEvaluationRequest {
                    agent_id: "agent:billing-v1".to_owned(),
                    tool_name: "chaski.publish".to_owned(),
                    arguments: json!({ "stream": "billing.invoices", "amount_usd": 50.0 }),
                    stream: None,
                    estimated_cost_usd: None,
                },
                100_000,
            )
            .await;
        assert_eq!(ok, ToolDecision::Allow);

        // 2. Denied tool
        let denied = engine
            .evaluate_at(
                &ToolEvaluationRequest {
                    agent_id: "agent:billing-v1".to_owned(),
                    tool_name: "chaski.delete_stream".to_owned(),
                    arguments: json!({}),
                    stream: None,
                    estimated_cost_usd: None,
                },
                100_000,
            )
            .await;
        assert!(matches!(denied, ToolDecision::Deny { .. }));

        // 3. Cost threshold triggers Auto-HITL
        let hitl = engine
            .evaluate_at(
                &ToolEvaluationRequest {
                    agent_id: "agent:billing-v1".to_owned(),
                    tool_name: "payments.refund".to_owned(),
                    arguments: json!({ "amount_usd": 1200.0 }),
                    stream: None,
                    estimated_cost_usd: None,
                },
                100_000,
            )
            .await;
        assert!(matches!(hitl, ToolDecision::EscalateHitl { .. }));

        // 4. Rate cap (3rd call to chaski.publish within 1 minute -> Deny)
        let _ = engine
            .evaluate_at(
                &ToolEvaluationRequest {
                    agent_id: "agent:billing-v1".to_owned(),
                    tool_name: "chaski.publish".to_owned(),
                    arguments: json!({ "stream": "billing.invoices" }),
                    stream: None,
                    estimated_cost_usd: None,
                },
                100_001,
            )
            .await;
        let capped = engine
            .evaluate_at(
                &ToolEvaluationRequest {
                    agent_id: "agent:billing-v1".to_owned(),
                    tool_name: "chaski.publish".to_owned(),
                    arguments: json!({ "stream": "billing.invoices" }),
                    stream: None,
                    estimated_cost_usd: None,
                },
                100_002,
            )
            .await;
        assert!(matches!(capped, ToolDecision::Deny { .. }));
    }
}
