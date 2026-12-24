//! RBAC, namespace isolation, per-event-type publish ACLs, and wildcard subscription filtering.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock};

use crate::error::{AuthError, AuthResult};
use crate::identity::{Principal, PrincipalKind};
use crate::replicated::Edit;
use crate::store::SecurityStore;

pub(crate) const STORE_KEY_RULES: &str = "auth.rbac_rules";

/// Broker action subject to RBAC/ACL evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    /// Publish an event to a stream (evaluated with `event_type`).
    Publish,
    /// Subscribe to a stream.
    Subscribe,
    /// Create a stream.
    CreateStream,
    /// Delete a stream.
    DeleteStream,
    /// Register or evolve a schema contract.
    RegisterSchema,
    /// Register/manage agents or tasks.
    ManageAgents,
    /// Approve or deny a Human-in-the-Loop (HITL) request.
    ApproveHitl,
    /// Modify live ACL policies (`_sys.policies`).
    ManagePolicies,
    /// Full administrative privileges.
    Admin,
}

/// Effect of an [`AclRule`]. Explicit `Deny` always overrides `Allow`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Effect {
    /// Permit matching requests.
    Allow,
    /// Deny matching requests (overrides any `Allow`).
    Deny,
}

/// Declarative RBAC/ACL rule supporting glob matching across subjects, namespaces, streams,
/// and per-event-type publish permissions (e.g. blocking `agent:*` from `approval.decided`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AclRule {
    /// Unique rule identifier.
    pub id: String,
    /// `allow` or `deny`.
    pub effect: Effect,
    /// Subject or role globs (e.g. `"agent:*"`, `"human:*"`, `"role:approver"`, `"*"`).
    pub subjects: Vec<String>,
    /// Matched actions.
    pub actions: Vec<Action>,
    /// Namespace globs (e.g. `"default"`, `"prod-*"`, `"*"`).
    #[serde(default = "wildcard_vec")]
    pub namespaces: Vec<String>,
    /// Stream name globs (e.g. `"orders"`, `"_sys.*"`, `"*"`).
    #[serde(default = "wildcard_vec")]
    pub streams: Vec<String>,
    /// `CloudEvents` `event_type` globs (e.g. `"approval.decided"`, `"order.*"`, `"*"`).
    #[serde(default = "wildcard_vec")]
    pub event_types: Vec<String>,
    /// Optional human-readable description.
    #[serde(default)]
    pub description: String,
}

fn wildcard_vec() -> Vec<String> {
    vec!["*".to_owned()]
}

/// Context for an authorization check.
#[derive(Debug, Clone)]
pub struct AuthzRequest<'a> {
    /// Action being performed.
    pub action: Action,
    /// Target tenant namespace.
    pub namespace: &'a str,
    /// Target stream or resource name.
    pub stream: &'a str,
    /// `CloudEvents` `event_type` (relevant for `Publish` and `Subscribe`).
    pub event_type: &'a str,
}

/// Thread-safe RBAC & per-event-type ACL engine with live hot-reload support.
#[derive(Debug)]
pub struct RbacEngine {
    rules: RwLock<BTreeMap<String, AclRule>>,
    /// Held during a change. Readers are not blocked while a cluster agrees on it.
    changing: Mutex<()>,
    store: Option<Arc<SecurityStore>>,
}

impl Default for RbacEngine {
    fn default() -> Self {
        Self::with_default_rules()
    }
}

fn saved_rules(store: &SecurityStore) -> Result<Option<BTreeMap<String, AclRule>>, String> {
    let mut saved: Option<BTreeMap<String, AclRule>> = store.load(STORE_KEY_RULES)?;
    // Earlier builds saved this default without the read restriction.
    if let Some(rule) = saved
        .as_mut()
        .and_then(|rules| rules.get_mut("deny-agent-sys-streams"))
        && rule.actions == [Action::Publish, Action::DeleteStream]
    {
        rule.actions.push(Action::Subscribe);
    }
    Ok(saved)
}

impl RbacEngine {
    /// Creates an [`RbacEngine`] pre-populated with Chaski's Zero-Trust default safety rules:
    /// 1. `deny-agent-approval-decided`: LLM/autonomous agents (`agent:*`) CANNOT publish `approval.decided`.
    /// 2. `deny-agent-sys-streams`: `agent:*` CANNOT read or write `_sys.*` streams.
    /// 3. `allow-approver-hitl`: `human:*` and `role:approver` can approve HITL & publish `approval.decided`.
    /// 4. `allow-agent-standard`: `agent:*` can publish/subscribe non-system streams & manage agents.
    /// 5. `allow-admin-all`: `role:admin` has full access.
    #[must_use]
    pub fn with_default_rules() -> Self {
        let mut map = BTreeMap::new();
        let defaults = vec![
            AclRule {
                id: "deny-agent-approval-decided".to_owned(),
                effect: Effect::Deny,
                subjects: vec!["agent:*".to_owned(), "spiffe://*".to_owned()],
                actions: vec![Action::Publish, Action::ApproveHitl],
                namespaces: vec!["*".to_owned()],
                streams: vec!["*".to_owned()],
                event_types: vec!["approval.decided".to_owned(), "hitl.decision.*".to_owned()],
                description:
                    "Prevent autonomous agents from forging human HITL approval decisions."
                        .to_owned(),
            },
            AclRule {
                id: "deny-agent-sys-streams".to_owned(),
                effect: Effect::Deny,
                subjects: vec!["agent:*".to_owned(), "spiffe://*".to_owned()],
                actions: vec![Action::Publish, Action::Subscribe, Action::DeleteStream],
                namespaces: vec!["*".to_owned()],
                streams: vec!["_sys.*".to_owned()],
                event_types: vec!["*".to_owned()],
                description: "Keep internal _sys.* audit and policy streams away from agents."
                    .to_owned(),
            },
            AclRule {
                id: "allow-approver-hitl".to_owned(),
                effect: Effect::Allow,
                subjects: vec!["human:*".to_owned(), "role:approver".to_owned()],
                actions: vec![Action::ApproveHitl, Action::Publish, Action::Subscribe],
                namespaces: vec!["*".to_owned()],
                streams: vec!["*".to_owned()],
                event_types: vec!["approval.decided".to_owned(), "hitl.*".to_owned()],
                description: "Allow human operators and approvers to resolve HITL approvals."
                    .to_owned(),
            },
            AclRule {
                id: "allow-agent-standard".to_owned(),
                effect: Effect::Allow,
                subjects: vec![
                    "agent:*".to_owned(),
                    "spiffe://*".to_owned(),
                    "role:agent".to_owned(),
                ],
                actions: vec![Action::Publish, Action::Subscribe, Action::ManageAgents],
                namespaces: vec!["*".to_owned()],
                streams: vec!["*".to_owned()],
                event_types: vec!["*".to_owned()],
                description:
                    "Default agent pub/sub and registration permissions within own namespace."
                        .to_owned(),
            },
            AclRule {
                id: "allow-admin-all".to_owned(),
                effect: Effect::Allow,
                subjects: vec!["role:admin".to_owned(), "admin:*".to_owned()],
                actions: vec![
                    Action::Publish,
                    Action::Subscribe,
                    Action::CreateStream,
                    Action::DeleteStream,
                    Action::RegisterSchema,
                    Action::ManageAgents,
                    Action::ApproveHitl,
                    Action::ManagePolicies,
                    Action::Admin,
                ],
                namespaces: vec!["*".to_owned()],
                streams: vec!["*".to_owned()],
                event_types: vec!["*".to_owned()],
                description: "Full administrative privileges.".to_owned(),
            },
        ];
        for r in defaults {
            map.insert(r.id.clone(), r);
        }
        Self {
            rules: RwLock::new(map),
            changing: Mutex::new(()),
            store: None,
        }
    }

    /// Restores the rule set saved in `store`, or starts from the defaults on first use.
    ///
    /// # Errors
    /// Returns [`AuthError::Storage`] if saved rules exist but cannot be read.
    pub fn with_store(store: Arc<SecurityStore>) -> AuthResult<Self> {
        let mut engine = Self::with_default_rules();
        if let Some(saved) = saved_rules(&store).map_err(AuthError::Storage)? {
            engine.rules = RwLock::new(saved);
        }
        engine.store = Some(store);
        Ok(engine)
    }

    /// Loads the saved rules again.
    pub(crate) async fn reload(&self) -> Result<(), String> {
        if let Some(saved) = self
            .store
            .as_ref()
            .map_or(Ok(None), |store| saved_rules(store))?
        {
            *self.rules.write().await = saved;
        }
        Ok(())
    }

    async fn begin(&self) -> AuthResult<Edit<'_>> {
        Edit::begin(self.store.as_ref(), STORE_KEY_RULES)
            .await
            .map_err(AuthError::Storage)
    }

    async fn save(&self, edit: Edit<'_>, rules: BTreeMap<String, AclRule>) -> AuthResult<()> {
        if !edit.save(&rules).await.map_err(AuthError::Storage)? {
            *self.rules.write().await = rules;
        }
        Ok(())
    }

    /// Inserts or updates an [`AclRule`] live (zero restart).
    ///
    /// # Errors
    /// Returns [`AuthError::Storage`] if the rule cannot be persisted. The active set is unchanged.
    pub async fn upsert_rule(&self, rule: AclRule) -> AuthResult<()> {
        let _changing = self.changing.lock().await;
        let edit = self.begin().await?;
        let mut next = self.rules.read().await.clone();
        next.insert(rule.id.clone(), rule);
        self.save(edit, next).await
    }

    /// Deletes an [`AclRule`] by `id`. Returns `true` if removed.
    ///
    /// # Errors
    /// Returns [`AuthError::Storage`] if the deletion cannot be persisted.
    pub async fn delete_rule(&self, id: &str) -> AuthResult<bool> {
        let _changing = self.changing.lock().await;
        let edit = self.begin().await?;
        let mut next = self.rules.read().await.clone();
        if next.remove(id).is_none() {
            return Ok(false);
        }
        self.save(edit, next).await?;
        Ok(true)
    }

    /// Evaluates read access to every event of a stream.
    ///
    /// A stream is delivered whole, so a rule that hides only some event types denies the read
    /// instead of leaking the rest of the condition to the consumer.
    ///
    /// # Errors
    /// Returns [`AuthError::NamespaceViolation`] or [`AuthError::Forbidden`].
    pub async fn authorize_stream_read(
        &self,
        principal: &Principal,
        namespace: &str,
        stream: &str,
    ) -> AuthResult<()> {
        let req = AuthzRequest {
            action: Action::Subscribe,
            namespace,
            stream,
            event_type: "",
        };
        self.authorize(principal, &req).await?;
        for rule in self.rules.read().await.values() {
            let mut any_type = rule.clone();
            any_type.event_types = wildcard_vec();
            if rule.effect == Effect::Deny && rule_matches(&any_type, principal, &req) {
                return Err(AuthError::Forbidden(format!(
                    "policy '{}' hides part of stream '{stream}' from '{}'",
                    rule.id, principal.subject
                )));
            }
        }
        Ok(())
    }

    /// Lists all active [`AclRule`]s sorted by ID.
    pub async fn list_rules(&self) -> Vec<AclRule> {
        self.rules.read().await.values().cloned().collect()
    }

    /// Evaluates whether `principal` is authorized to execute `req`.
    ///
    /// Order of evaluation:
    /// 1. Namespace isolation check (`principal.allows_namespace(req.namespace)`).
    /// 2. Explicit `Deny` rules (always win, even over `Allow`).
    /// 3. Explicit `Allow` rules (or `PrincipalKind::Admin`).
    /// 4. Default deny.
    ///
    /// # Errors
    /// Returns [`AuthError::NamespaceViolation`] or [`AuthError::Forbidden`].
    pub async fn authorize(&self, principal: &Principal, req: &AuthzRequest<'_>) -> AuthResult<()> {
        if !principal.allows_namespace(req.namespace) {
            return Err(AuthError::NamespaceViolation {
                subject: principal.subject.clone(),
                namespace: req.namespace.to_owned(),
            });
        }

        if matches!(
            req.action,
            Action::Publish | Action::CreateStream | Action::DeleteStream
        ) && is_task_stream(req.stream)
            && !principal.is_global_admin()
        {
            return Err(AuthError::Forbidden(format!(
                "only the broker writes to '{}'",
                req.stream
            )));
        }
        if req.action == Action::Subscribe
            && is_work_of_another_agent(&principal.subject, req.stream)
        {
            return Err(AuthError::Forbidden(format!(
                "'{}' holds the work of another agent",
                req.stream
            )));
        }

        let rules = self.rules.read().await;
        let mut allowed = principal.kind == PrincipalKind::Admin;

        for rule in rules.values() {
            if !rule_matches(rule, principal, req) {
                continue;
            }
            match rule.effect {
                Effect::Deny => {
                    return Err(AuthError::Forbidden(format!(
                        "denied by policy '{}' for subject '{}' (action={:?}, stream='{}', event_type='{}')",
                        rule.id, principal.subject, req.action, req.stream, req.event_type
                    )));
                }
                Effect::Allow => {
                    allowed = true;
                }
            }
        }

        if allowed {
            Ok(())
        } else {
            Err(AuthError::Forbidden(format!(
                "no allow rule matched subject '{}' for action {:?} on {}/{} ({})",
                principal.subject, req.action, req.namespace, req.stream, req.event_type
            )))
        }
    }
}

/// Task history, and the streams that hand work to agents. An event forged there would be taken
/// for a task, so no rule can open them.
fn is_task_stream(stream: &str) -> bool {
    stream == "_sys.tasks"
        || stream
            .strip_prefix("agent.")
            .is_some_and(|rest| rest.strip_suffix(".tasks").is_some())
}

/// Whether an agent with this `subject` would read tasks that are not its own.
fn is_work_of_another_agent(subject: &str, stream: &str) -> bool {
    if !(subject.starts_with("agent:") || subject.starts_with("spiffe://")) {
        return false;
    }
    let Some(owner) = stream
        .strip_prefix("agent.")
        .and_then(|rest| rest.strip_suffix(".tasks"))
    else {
        return false;
    };
    // Stream names encode the characters they cannot hold. `%25` comes last, because it is the
    // escape character itself.
    let owner = owner
        .replace("%2F", "/")
        .replace("%5C", "\\")
        .replace("%25", "%");
    let id = |name: &str| name.strip_prefix("agent:").unwrap_or(name).to_owned();
    id(&owner) != id(subject)
}

fn rule_matches(rule: &AclRule, principal: &Principal, req: &AuthzRequest<'_>) -> bool {
    if !rule.actions.contains(&req.action) {
        return false;
    }
    let subject_ok = rule.subjects.iter().any(|pat| {
        if let Some(role_pat) = pat.strip_prefix("role:") {
            principal.roles.iter().any(|r| matches_glob(role_pat, r))
        } else {
            matches_glob(pat, &principal.subject)
        }
    });
    if !subject_ok {
        return false;
    }
    if !rule
        .namespaces
        .iter()
        .any(|p| matches_glob(p, req.namespace))
    {
        return false;
    }
    if !rule.streams.iter().any(|p| matches_glob(p, req.stream)) {
        return false;
    }
    if !rule
        .event_types
        .iter()
        .any(|p| matches_glob(p, req.event_type))
    {
        return false;
    }
    true
}

/// Evaluates whether a subscriber's wildcard event-type patterns match `event_type`.
/// Empty pattern slice matches all event types.
#[must_use]
pub fn filter_event_type(patterns: &[String], event_type: &str) -> bool {
    if patterns.is_empty() {
        return true;
    }
    patterns.iter().any(|p| matches_glob(p, event_type))
}

/// Simple glob matcher supporting `*` (zero or more chars) and `?` (single char).
#[must_use]
pub fn matches_glob(pattern: &str, value: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let v: Vec<char> = value.chars().collect();
    let (mut pi, mut vi) = (0usize, 0usize);
    let (mut star_idx, mut match_idx) = (None, 0usize);

    while vi < v.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == v[vi]) {
            pi += 1;
            vi += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            match_idx = vi;
            pi += 1;
        } else if let Some(s) = star_idx {
            pi = s + 1;
            match_idx += 1;
            vi = match_idx;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

#[cfg(test)]
mod tests {
    use super::is_work_of_another_agent;

    #[test]
    fn an_agent_reads_only_its_own_work() {
        for (subject, stream, foreign) in [
            ("agent:a", "agent.a.tasks", false),
            ("agent:a", "agent.agent:a.tasks", false),
            ("agent:a", "agent.b.tasks", true),
            (
                "spiffe://corp/a",
                "agent.spiffe:%2F%2Fcorp%2Fa.tasks",
                false,
            ),
            ("spiffe://corp/a", "agent.spiffe:%2F%2Fcorp%2Fb.tasks", true),
            ("agent:a/b", "agent.a%252Fb.tasks", true),
            ("agent:a", "agent.b.results", false),
            ("human:ana", "agent.b.tasks", false),
        ] {
            assert_eq!(
                is_work_of_another_agent(subject, stream),
                foreign,
                "{subject} on {stream}"
            );
        }
    }
}
