//! Unified [`SecurityManager`] facade combining `AuthN`, RBAC/ACL, tamper-evident audit,
//! `_sys.metadata.changes`, and live Policy-as-Events (`_sys.policies`).

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use chaski_core::{Broker, now_ns};
use serde_json::json;
use tokio::sync::RwLock;

use crate::audit::{AuditChain, AuditEntry, AuditPolicy, AuditStats, AuditVerifyReport};
use crate::egress::{EgressFirewall, EgressPolicy, EgressViolation, ValidatedTarget};
use crate::error::{AuthError, AuthResult};
use crate::governance::{
    PolicyChangeKind, PolicyEvent, metadata_change, publish_metadata_change, publish_policy_event,
};
use crate::guardrails::{
    DataPlaneGuardrailPolicy, DataPlaneGuardrails, GuardrailScanResult, GuardrailStatsSnapshot,
    GuardrailViolation,
};
use crate::identity::{
    ApiKeyRecord, ApiKeyStore, JwtVerifier, Principal, principal_from_mtls_subject,
};
use crate::privacy::{PrivacyEngine, SubjectKeyStatus};
use crate::provenance::{ProvenanceEngine, ProvenanceError, ProvenanceVerification};
use crate::rbac::{AclRule, Action, AuthzRequest, RbacEngine};
use crate::sandbox::{ToolDecision, ToolEvaluationRequest, ToolSandboxEngine};
use crate::store::SecurityStore;

const STORE_KEY_EGRESS: &str = "egress.policy";
const STORE_KEY_GUARDRAILS: &str = "guardrails.policy";
const STORE_KEY_ENFORCE: &str = "auth.enforce_mode";
const STORE_KEY_AUDIT_POLICY: &str = "auth.audit_policy";

fn trust_mtls_header_from_env() -> bool {
    std::env::var("CHASKI_TRUST_MTLS_PROXY_HEADER")
        .is_ok_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

/// Central security & governance controller for a Chaski broker node.
#[derive(Debug)]
pub struct SecurityManager {
    broker: Arc<Broker>,
    api_keys: ApiKeyStore,
    jwt_verifier: RwLock<Option<JwtVerifier>>,
    rbac: RbacEngine,
    audit: AuditChain,
    egress: Arc<EgressFirewall>,
    guardrails: Arc<DataPlaneGuardrails>,
    provenance: Arc<ProvenanceEngine>,
    privacy: Arc<PrivacyEngine>,
    sandbox: Arc<ToolSandboxEngine>,
    store: Option<Arc<SecurityStore>>,
    enforce_mode: AtomicBool,
    trust_mtls_header: AtomicBool,
}

impl SecurityManager {
    /// Creates a new in-memory [`SecurityManager`] with Zero-Trust default ACL rules.
    ///
    /// `enforce_mode` defaults to `false` for frictionless local development and can be
    /// toggled at runtime via [`Self::set_enforce_mode`].
    #[must_use]
    pub fn new(broker: Arc<Broker>, enforce_mode: bool) -> Self {
        let audit = AuditChain::new(Arc::clone(&broker));
        Self {
            broker,
            api_keys: ApiKeyStore::new(),
            jwt_verifier: RwLock::new(None),
            rbac: RbacEngine::with_default_rules(),
            audit,
            egress: Arc::new(EgressFirewall::new(EgressPolicy::from_env())),
            guardrails: Arc::new(DataPlaneGuardrails::new(
                DataPlaneGuardrailPolicy::from_env(),
            )),
            provenance: Arc::new(ProvenanceEngine::new()),
            privacy: Arc::new(PrivacyEngine::from_env_or_random()),
            sandbox: Arc::new(ToolSandboxEngine::new()),
            store: None,
            enforce_mode: AtomicBool::new(enforce_mode),
            trust_mtls_header: AtomicBool::new(trust_mtls_header_from_env()),
        }
    }

    /// Opens a durable [`SecurityManager`] backed by `redb` at `db_path`, ensuring full
    /// restart safety for `enforce_mode`, API keys, RBAC rules, Ed25519 keys, PII Master
    /// KEK & wrapped DEKs / crypto-shredded tombstones, Tool Sandbox policies, SSRF Egress
    /// policy, and Data-Plane Guardrails.
    ///
    /// # Errors
    /// Returns [`AuthError::InvalidPolicy`] if the `redb` file cannot be opened or if
    /// `CHASKI_MASTER_KEK_B64` is explicitly set to an invalid value.
    pub fn open(broker: Arc<Broker>, enforce_mode: bool, db_path: &Path) -> AuthResult<Self> {
        let store = Arc::new(SecurityStore::open(db_path).map_err(AuthError::InvalidPolicy)?);
        let audit = AuditChain::new(Arc::clone(&broker));
        if let Some(saved_policy) = store.get_json::<AuditPolicy>(STORE_KEY_AUDIT_POLICY) {
            audit.set_policy(saved_policy);
        }
        let egress_policy = store
            .get_json::<EgressPolicy>(STORE_KEY_EGRESS)
            .unwrap_or_else(EgressPolicy::from_env);
        let guardrail_policy = store
            .get_json::<DataPlaneGuardrailPolicy>(STORE_KEY_GUARDRAILS)
            .unwrap_or_else(DataPlaneGuardrailPolicy::from_env);
        let restored_enforce = store
            .get_json::<bool>(STORE_KEY_ENFORCE)
            .unwrap_or(enforce_mode);
        let privacy = PrivacyEngine::try_with_store(Arc::clone(&store))
            .map_err(|e| AuthError::InvalidPolicy(e.to_string()))?;

        Ok(Self {
            broker,
            api_keys: ApiKeyStore::with_store(Arc::clone(&store)),
            jwt_verifier: RwLock::new(None),
            rbac: RbacEngine::with_store(Arc::clone(&store)),
            audit,
            egress: Arc::new(EgressFirewall::new(egress_policy)),
            guardrails: Arc::new(DataPlaneGuardrails::new(guardrail_policy)),
            provenance: Arc::new(ProvenanceEngine::with_store(Arc::clone(&store))),
            privacy: Arc::new(privacy),
            sandbox: Arc::new(ToolSandboxEngine::with_store(Arc::clone(&store))),
            store: Some(store),
            enforce_mode: AtomicBool::new(restored_enforce),
            trust_mtls_header: AtomicBool::new(trust_mtls_header_from_env()),
        })
    }

    /// Returns the shared Policy-as-Code Least-Privilege Tool Sandbox engine.
    #[must_use]
    pub fn sandbox(&self) -> Arc<ToolSandboxEngine> {
        Arc::clone(&self.sandbox)
    }

    /// Evaluates a tool invocation against least-privilege sandbox policies and records
    /// tamper-evident audit entries on denial or Auto-HITL escalation.
    pub async fn evaluate_tool_call(&self, req: &ToolEvaluationRequest) -> ToolDecision {
        let decision = self.sandbox.evaluate(req).await;
        match &decision {
            ToolDecision::Allow => {}
            ToolDecision::Deny { reason, .. } => {
                self.audit
                    .append(
                        &req.agent_id,
                        "tool_sandbox",
                        "default",
                        req.stream.as_deref().unwrap_or("_sys.mcp"),
                        &req.tool_name,
                        "deny",
                        reason,
                    )
                    .await;
            }
            ToolDecision::EscalateHitl { reason, .. } => {
                self.audit
                    .append(
                        &req.agent_id,
                        "tool_hitl_escalate",
                        "default",
                        req.stream.as_deref().unwrap_or("_sys.mcp"),
                        &req.tool_name,
                        "escalate_hitl",
                        reason,
                    )
                    .await;
            }
        }
        decision
    }

    /// Returns a handle to the durable [`SecurityStore`], if opened with persistence.
    #[must_use]
    pub fn store(&self) -> Option<Arc<SecurityStore>> {
        self.store.clone()
    }

    /// Returns the shared PII field-level envelope encryption & crypto-shredding engine.
    #[must_use]
    pub fn privacy(&self) -> Arc<PrivacyEngine> {
        Arc::clone(&self.privacy)
    }

    /// Permanently crypto-shreds `subject_id`'s DEK, returning an error if persisting the
    /// erasure tombstone fails, and records a tamper-evident audit entry on success.
    ///
    /// # Errors
    /// Returns [`crate::privacy::PrivacyError`] if durable persistence fails.
    pub async fn try_shred_subject_key(
        &self,
        subject_id: &str,
        actor: &str,
    ) -> Result<SubjectKeyStatus, crate::privacy::PrivacyError> {
        let status = self.privacy.try_shred_subject_key(subject_id).await?;
        self.audit
            .append(
                actor,
                "privacy.crypto_shred",
                "default",
                subject_id,
                "",
                "shredded",
                "DEK permanently destroyed (LGPD/GDPR right to erasure)",
            )
            .await;
        Ok(status)
    }

    /// Permanently crypto-shreds `subject_id`'s DEK and records a tamper-evident audit entry.
    pub async fn shred_subject_key(&self, subject_id: &str, actor: &str) -> SubjectKeyStatus {
        let status = self.privacy.shred_subject_key(subject_id).await;
        self.audit
            .append(
                actor,
                "crypto_shred",
                "default",
                "_sys.privacy",
                "privacy.subject_shredded",
                "allow",
                &format!("permanently destroyed DEK for subject '{subject_id}'"),
            )
            .await;
        status
    }

    /// Returns the shared Ed25519 provenance & delegation engine.
    #[must_use]
    pub fn provenance(&self) -> Arc<ProvenanceEngine> {
        Arc::clone(&self.provenance)
    }

    /// Verifies cryptographic Ed25519 provenance and optional delegation chain on an incoming
    /// event envelope, recording a tamper-evident audit entry on rejection.
    ///
    /// # Errors
    /// Returns [`ProvenanceError`] if the signature or delegation chain is invalid, revoked,
    /// expired, or attempts privilege escalation.
    pub async fn verify_event_provenance(
        &self,
        namespace: &str,
        stream: &str,
        env: &mut chaski_proto::v1::CloudEventEnvelope,
    ) -> Result<ProvenanceVerification, ProvenanceError> {
        let res = self
            .provenance
            .verify_event(namespace, stream, env, now_ns())
            .await;
        if let Err(ref err) = res {
            let signer = env
                .headers
                .get(crate::provenance::SIGNER_HEADER)
                .map_or("unsigned", String::as_str);
            self.audit
                .append(
                    signer,
                    "provenance_verify",
                    namespace,
                    stream,
                    &env.event_type,
                    "deny",
                    &err.to_string(),
                )
                .await;
        }
        res
    }

    /// Returns the shared data-plane guardrails engine.
    #[must_use]
    pub fn guardrails(&self) -> Arc<DataPlaneGuardrails> {
        Arc::clone(&self.guardrails)
    }

    /// Returns the active [`DataPlaneGuardrailPolicy`].
    pub async fn guardrail_policy(&self) -> DataPlaneGuardrailPolicy {
        self.guardrails.policy().await
    }

    /// Returns cumulative data-plane guardrail telemetry.
    #[must_use]
    pub fn guardrail_stats(&self) -> GuardrailStatsSnapshot {
        self.guardrails.stats()
    }

    /// Updates the active [`DataPlaneGuardrailPolicy`] and records a tamper-evident audit entry.
    pub async fn set_guardrail_policy(&self, policy: DataPlaneGuardrailPolicy, actor: &str) {
        let reason = format!(
            "secret_mode={:?}, prompt_injection_mode={:?}, exempt_streams={}",
            policy.secret_mode,
            policy.prompt_injection_mode,
            policy.exempt_streams.len(),
        );
        if let Some(store) = &self.store {
            let _ = store.put_json(STORE_KEY_GUARDRAILS, &policy);
        }
        self.guardrails.set_policy(policy).await;
        self.audit
            .append(
                actor,
                "guardrails.policy.update",
                "default",
                "dataplane_guardrails",
                "",
                "allow",
                &reason,
            )
            .await;
    }

    /// Inspects an event payload before persistence according to active data-plane guardrails.
    ///
    /// # Errors
    /// Returns [`GuardrailViolation`] if a guardrail rule blocks the payload.
    pub async fn inspect_event_payload(
        &self,
        stream: &str,
        payload: &[u8],
    ) -> Result<GuardrailScanResult, GuardrailViolation> {
        self.guardrails.inspect_event(stream, payload).await
    }

    /// Returns the shared SSRF & egress firewall instance.
    #[must_use]
    pub fn egress(&self) -> Arc<EgressFirewall> {
        Arc::clone(&self.egress)
    }

    /// Returns the active [`EgressPolicy`].
    pub async fn egress_policy(&self) -> EgressPolicy {
        self.egress.policy().await
    }

    /// Updates the active [`EgressPolicy`] and records a tamper-evident audit entry.
    pub async fn set_egress_policy(&self, policy: EgressPolicy, actor: &str) {
        if let Some(store) = &self.store {
            let _ = store.put_json(STORE_KEY_EGRESS, &policy);
        }
        self.egress.set_policy(policy.clone()).await;
        let reason = format!(
            "enabled={}, allow_private_ips={}, require_https={}, allowed={}, blocked={}",
            policy.enabled,
            policy.allow_private_ips,
            policy.require_https,
            policy.allowed_hosts.len(),
            policy.blocked_hosts.len(),
        );
        self.audit
            .append(
                actor,
                "egress.policy.update",
                "default",
                "egress_firewall",
                "",
                "allow",
                &reason,
            )
            .await;
    }

    /// Validates an outbound URL against the active SSRF & egress firewall.
    ///
    /// # Errors
    /// Returns [`EgressViolation`] if the target URL violates egress policy.
    pub async fn validate_egress_url(
        &self,
        raw_url: &str,
    ) -> Result<ValidatedTarget, EgressViolation> {
        self.egress.validate_url(raw_url).await
    }

    /// Returns whether strict authentication & RBAC enforcement is currently active.
    #[must_use]
    pub fn is_enforcing(&self) -> bool {
        self.enforce_mode.load(Ordering::Relaxed)
    }

    /// Enables or disables strict enforcement mode and persists the setting to `security.redb`.
    pub fn set_enforce_mode(&self, enforce: bool) {
        self.enforce_mode.store(enforce, Ordering::Relaxed);
        if let Some(store) = &self.store {
            let _ = store.put_json(STORE_KEY_ENFORCE, &enforce);
        }
    }

    /// Returns live telemetry for the dedicated batched audit writer.
    #[must_use]
    pub fn audit_stats(&self) -> AuditStats {
        self.audit.stats()
    }

    /// Returns the active [`AuditPolicy`] (`BestEffort` vs `Mandatory`).
    #[must_use]
    pub fn audit_policy(&self) -> AuditPolicy {
        self.audit.policy()
    }

    /// Updates and persists the [`AuditPolicy`] for regulated environments.
    pub fn set_audit_policy(&self, policy: AuditPolicy) {
        self.audit.set_policy(policy);
        if let Some(store) = &self.store {
            let _ = store.put_json(STORE_KEY_AUDIT_POLICY, &policy);
        }
    }

    /// Configures whether the reverse-proxy `X-Client-Cert-Subject` header is trusted for mTLS
    /// authentication (defaults to `false` to prevent header spoofing).
    pub fn set_trust_mtls_header(&self, trust: bool) {
        self.trust_mtls_header.store(trust, Ordering::Relaxed);
    }

    /// Configures the HS256 JWT verifier.
    pub async fn set_jwt_verifier(&self, verifier: JwtVerifier) {
        *self.jwt_verifier.write().await = Some(verifier);
    }

    /// Issues a new API key, audits creation, and emits a `_sys.metadata.changes` event.
    pub async fn create_api_key(
        &self,
        principal: Principal,
        expires_at_ns: i64,
        actor: &str,
    ) -> (String, ApiKeyRecord) {
        let (token, record) = self.api_keys.create_key(principal, expires_at_ns).await;
        self.audit
            .append(
                actor,
                "key.create",
                "default",
                &record.key_id,
                "",
                "applied",
                &format!("subject={}", record.principal.subject),
            )
            .await;
        publish_metadata_change(
            &self.broker,
            &metadata_change(
                "api_key",
                &record.key_id,
                "created",
                "default",
                actor,
                json!({ "subject": record.principal.subject }),
            ),
        )
        .await;
        (token, record)
    }

    /// Revokes an API key by `key_id`.
    pub async fn revoke_api_key(&self, key_id: &str, actor: &str) -> bool {
        let revoked = self.api_keys.revoke_key(key_id).await;
        if revoked {
            self.audit
                .append(actor, "key.revoke", "default", key_id, "", "applied", "")
                .await;
            publish_metadata_change(
                &self.broker,
                &metadata_change("api_key", key_id, "revoked", "default", actor, json!({})),
            )
            .await;
        }
        revoked
    }

    /// Lists all API key metadata records (secrets are never stored).
    pub async fn list_api_keys(&self) -> Vec<ApiKeyRecord> {
        self.api_keys.list_keys().await
    }

    /// Authenticates a caller from `Authorization` bearer token (API key `chk_ak_*` or JWT)
    /// or mTLS client certificate subject (`X-Client-Cert-Subject` / SPIFFE URI).
    ///
    /// When `enforce_mode == false` and no credentials are supplied, returns [`Principal::anonymous`].
    ///
    /// # Errors
    /// Returns [`AuthError::Unauthenticated`], [`AuthError::InvalidCredential`], or [`AuthError::Expired`].
    pub async fn authenticate(
        &self,
        authorization_header: Option<&str>,
        mtls_subject: Option<&str>,
    ) -> AuthResult<Principal> {
        if let Some(auth) = authorization_header {
            let token = auth
                .strip_prefix("Bearer ")
                .or_else(|| auth.strip_prefix("bearer "))
                .unwrap_or(auth)
                .trim();

            if token.starts_with("chk_ak_") {
                return self.api_keys.verify_key(token).await;
            }
            if token.contains('.') {
                let guard = self.jwt_verifier.read().await;
                let verifier = guard.as_ref().ok_or_else(|| {
                    AuthError::InvalidCredential("JWT verifier not configured".to_owned())
                })?;
                return verifier.verify(token);
            }
            return Err(AuthError::InvalidCredential(
                "unrecognized Authorization credential format".to_owned(),
            ));
        }

        if self.trust_mtls_header.load(Ordering::Relaxed)
            && let Some(subj) = mtls_subject
            && let Some(p) = principal_from_mtls_subject(subj)
        {
            return Ok(p);
        }

        if !self.is_enforcing() {
            return Ok(Principal::anonymous());
        }

        Err(AuthError::Unauthenticated(
            "missing Authorization bearer token or mTLS client identity".to_owned(),
        ))
    }

    /// Authorizes `principal` for `req` and appends a tamper-evident entry to `_sys.audit.security`.
    ///
    /// # Errors
    /// Returns [`AuthError::NamespaceViolation`] or [`AuthError::Forbidden`].
    pub async fn authorize(&self, principal: &Principal, req: &AuthzRequest<'_>) -> AuthResult<()> {
        if !self.is_enforcing() && principal.auth_method == "anonymous" {
            return Ok(());
        }
        let res = self.rbac.authorize(principal, req).await;
        let (outcome, reason) = match &res {
            Ok(()) => ("allow", String::new()),
            Err(e) => ("deny", e.to_string()),
        };
        let action_str = format!("{:?}", req.action).to_ascii_lowercase();
        if self.audit.policy() == AuditPolicy::Mandatory {
            self.audit
                .try_append(
                    &principal.subject,
                    &action_str,
                    req.namespace,
                    req.stream,
                    req.event_type,
                    outcome,
                    &reason,
                )
                .await?;
        } else {
            self.audit
                .append(
                    &principal.subject,
                    &action_str,
                    req.namespace,
                    req.stream,
                    req.event_type,
                    outcome,
                    &reason,
                )
                .await;
        }
        res
    }

    /// Live Policy-as-Events: upserts an [`AclRule`] in-place (zero restart), publishes to
    /// `_sys.policies`, emits `_sys.metadata.changes`, and appends to `_sys.audit.security`.
    ///
    /// # Errors
    /// Returns [`AuthError::InvalidPolicy`] if `rule.id` is empty.
    pub async fn upsert_policy(
        &self,
        rule: AclRule,
        actor: &str,
        reason: &str,
    ) -> AuthResult<PolicyEvent> {
        if rule.id.trim().is_empty() {
            return Err(AuthError::InvalidPolicy(
                "policy rule id cannot be empty".to_owned(),
            ));
        }
        let policy_id = rule.id.clone();
        self.rbac.upsert_rule(rule.clone()).await;

        let ev = PolicyEvent {
            policy_id: policy_id.clone(),
            kind: PolicyChangeKind::Upsert,
            rule: Some(rule),
            actor: actor.to_owned(),
            reason: reason.to_owned(),
            timestamp_ns: now_ns(),
        };
        publish_policy_event(&self.broker, &ev).await;
        publish_metadata_change(
            &self.broker,
            &metadata_change(
                "policy",
                &policy_id,
                "updated",
                "default",
                actor,
                json!({ "reason": reason }),
            ),
        )
        .await;
        self.audit
            .append(
                actor,
                "policy.upsert",
                "default",
                &policy_id,
                "",
                "applied",
                reason,
            )
            .await;
        Ok(ev)
    }

    /// Live Policy-as-Events: deletes an [`AclRule`] live and emits `_sys.policies` + audit events.
    pub async fn delete_policy(&self, policy_id: &str, actor: &str, reason: &str) -> bool {
        let removed = self.rbac.delete_rule(policy_id).await;
        if removed {
            let ev = PolicyEvent {
                policy_id: policy_id.to_owned(),
                kind: PolicyChangeKind::Delete,
                rule: None,
                actor: actor.to_owned(),
                reason: reason.to_owned(),
                timestamp_ns: now_ns(),
            };
            publish_policy_event(&self.broker, &ev).await;
            publish_metadata_change(
                &self.broker,
                &metadata_change(
                    "policy",
                    policy_id,
                    "deleted",
                    "default",
                    actor,
                    json!({ "reason": reason }),
                ),
            )
            .await;
            self.audit
                .append(
                    actor,
                    "policy.delete",
                    "default",
                    policy_id,
                    "",
                    "applied",
                    reason,
                )
                .await;
        }
        removed
    }

    /// Lists all active RBAC/ACL rules.
    pub async fn list_policies(&self) -> Vec<AclRule> {
        self.rbac.list_rules().await
    }

    /// Reads recent tamper-evident security audit entries.
    ///
    /// # Errors
    /// Returns [`AuthError`] on storage/decoding failure.
    pub async fn read_audit_entries(&self, limit: usize) -> AuthResult<Vec<AuditEntry>> {
        self.audit.read_entries(limit).await
    }

    /// Verifies the cryptographic hash chain of `_sys.audit.security`.
    ///
    /// # Errors
    /// Returns [`AuthError::AuditTampered`] if any entry was modified or missing.
    pub async fn verify_audit_chain(&self) -> AuthResult<AuditVerifyReport> {
        self.audit.verify_stored_chain().await
    }

    /// Convenience helper for checking `Publish` permission on `(namespace, stream, event_type)`.
    ///
    /// # Errors
    /// Returns [`AuthError`] if denied.
    pub async fn authorize_publish(
        &self,
        principal: &Principal,
        namespace: &str,
        stream: &str,
        event_type: &str,
    ) -> AuthResult<()> {
        self.authorize(
            principal,
            &AuthzRequest {
                action: Action::Publish,
                namespace,
                stream,
                event_type,
            },
        )
        .await
    }
}
