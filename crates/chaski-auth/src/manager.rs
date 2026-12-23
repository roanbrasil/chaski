//! Unified [`SecurityManager`] facade combining `AuthN`, RBAC/ACL, tamper-evident audit,
//! `_sys.metadata.changes`, and live Policy-as-Events (`_sys.policies`).

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use chaski_core::{Broker, now_ns};
use serde_json::json;
use tokio::sync::{Mutex, RwLock};

use crate::audit::{
    AuditChain, AuditEntry, AuditPolicy, AuditStats, AuditVerifyReport, DEFAULT_AUDIT_MAX_BATCH,
    DEFAULT_AUDIT_QUEUE_CAPACITY, audit_timing,
};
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
    ApiKeyRecord, ApiKeyStore, JwtVerifier, Principal, is_live, principal_from_mtls_subject,
};
use crate::privacy::{PrivacyEngine, PrivacyError, SubjectKeyStatus};
use crate::provenance::{ProvenanceEngine, ProvenanceError, ProvenanceVerification};
use crate::rbac::{AclRule, Action, AuthzRequest, RbacEngine};
use crate::replicated::{Edit, Refresh, ReplicatedStore};
use crate::sandbox::{ToolDecision, ToolEvaluationRequest, ToolSandboxEngine};
use crate::store::SecurityStore;

const STORE_KEY_EGRESS: &str = "egress.policy";
const STORE_KEY_GUARDRAILS: &str = "guardrails.policy";
const STORE_KEY_ENFORCE: &str = "auth.enforce_mode";
const STORE_KEY_AUDIT_POLICY: &str = "auth.audit_policy";

/// Kind of the Raft entries that carry security state.
pub const SECURITY_KIND: &str = "security.state";
/// Sections that every member of a cluster holds.
const REPLICATED: &[&str] = &[
    crate::identity::STORE_KEY_API_KEYS,
    crate::rbac::STORE_KEY_RULES,
    crate::sandbox::STORE_KEY_POLICIES,
    crate::provenance::STORE_KEY_RECORDS,
    crate::provenance::STORE_KEY_REQUIRE_SIGNED,
    STORE_KEY_EGRESS,
    STORE_KEY_GUARDRAILS,
    STORE_KEY_ENFORCE,
    STORE_KEY_AUDIT_POLICY,
];

/// Looks up the PII field paths a stream's registered schema declares, by `(namespace, stream)`.
pub type SchemaPiiLookup = Arc<dyn Fn(&str, &str) -> Vec<String> + Send + Sync>;

/// An authenticated caller plus what is needed to notice that the credential stopped being valid
/// while a long-lived subscription is still open.
#[derive(Debug, Clone)]
pub struct Session {
    /// Verified identity.
    pub principal: Principal,
    key_id: Option<String>,
    expires_at_ns: i64,
}

impl Session {
    /// Wraps an identity established outside [`SecurityManager`].
    #[must_use]
    pub const fn permanent(principal: Principal) -> Self {
        Self {
            principal,
            key_id: None,
            expires_at_ns: 0,
        }
    }
}

/// Central security & governance controller for a Chaski broker node.
pub struct SecurityManager {
    broker: Arc<Broker>,
    api_keys: ApiKeyStore,
    jwt_verifier: RwLock<Option<JwtVerifier>>,
    rbac: RbacEngine,
    audit: AuditChain,
    /// An allowed operation waits until its audit entry is on disk.
    audit_required: AtomicBool,
    audit_locked: AtomicBool,
    egress: Arc<EgressFirewall>,
    guardrails: Arc<DataPlaneGuardrails>,
    provenance: Arc<ProvenanceEngine>,
    privacy: Arc<PrivacyEngine>,
    sandbox: Arc<ToolSandboxEngine>,
    store: Option<Arc<SecurityStore>>,
    /// Held while a policy of this struct changes.
    changing: Mutex<()>,
    enforce_mode: AtomicBool,
    /// Set when the operator configured an administrator credential: enforcement cannot be
    /// switched off through the API.
    enforce_locked: bool,
    schema_pii: OnceLock<SchemaPiiLookup>,
}

impl std::fmt::Debug for SecurityManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecurityManager")
            .field("enforce_mode", &self.enforce_mode)
            .field("enforce_locked", &self.enforce_locked)
            .finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl Refresh for SecurityManager {
    async fn refresh(&self, key: &str) -> Result<(), String> {
        match key {
            crate::identity::STORE_KEY_API_KEYS => self.api_keys.reload().await?,
            crate::rbac::STORE_KEY_RULES => self.rbac.reload().await?,
            crate::sandbox::STORE_KEY_POLICIES => self.sandbox.reload().await?,
            crate::provenance::STORE_KEY_RECORDS | crate::provenance::STORE_KEY_REQUIRE_SIGNED => {
                self.provenance.reload().await.map_err(|e| e.to_string())?;
            }
            STORE_KEY_EGRESS => {
                if let Some(policy) = self.saved(key)? {
                    self.egress.set_policy(policy).await;
                }
            }
            STORE_KEY_GUARDRAILS => {
                if let Some(policy) = self.saved(key)? {
                    self.guardrails.set_policy(policy).await;
                }
            }
            // The configuration of this member can demand more than the cluster, never less.
            STORE_KEY_ENFORCE => {
                if let Some(enforce) = self.saved::<bool>(key)? {
                    self.enforce_mode
                        .store(enforce || self.enforce_locked, Ordering::SeqCst);
                }
            }
            STORE_KEY_AUDIT_POLICY => {
                if let Some(policy) = self.saved::<AuditPolicy>(key)? {
                    self.audit_required.store(
                        policy == AuditPolicy::Mandatory
                            || self.audit_locked.load(Ordering::SeqCst),
                        Ordering::SeqCst,
                    );
                }
            }
            _ => return Err(format!("unknown security section '{key}'")),
        }
        Ok(())
    }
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
            audit_required: AtomicBool::new(false),
            audit_locked: AtomicBool::new(false),
            egress: Arc::new(EgressFirewall::new(EgressPolicy::from_env())),
            guardrails: Arc::new(DataPlaneGuardrails::new(
                DataPlaneGuardrailPolicy::from_env(),
            )),
            provenance: Arc::new(ProvenanceEngine::new()),
            privacy: Arc::new(PrivacyEngine::from_env_or_random()),
            sandbox: Arc::new(ToolSandboxEngine::new()),
            store: None,
            changing: Mutex::new(()),
            enforce_mode: AtomicBool::new(enforce_mode),
            enforce_locked: false,
            schema_pii: OnceLock::new(),
        }
    }

    /// Opens a durable [`SecurityManager`] backed by `redb` at `db_path`, ensuring full
    /// restart safety for API keys, ACL rules, the enforcement flag, Ed25519 keys, PII Master
    /// KEK & wrapped DEKs / crypto-shredded tombstones, Tool Sandbox policies, SSRF Egress
    /// policy, and Data-Plane Guardrails.
    ///
    /// `enforce_locked` keeps enforcement on for the life of the process. Otherwise the last
    /// value set with [`Self::set_enforce_mode`] applies.
    ///
    /// # Errors
    /// Returns [`AuthError`] if any security state exists but cannot be read. The broker must not
    /// start with more permissive defaults than the operator saved.
    pub fn open(broker: Arc<Broker>, enforce_locked: bool, db_path: &Path) -> AuthResult<Self> {
        let store = Arc::new(SecurityStore::open(db_path).map_err(AuthError::Storage)?);
        Self::open_store(broker, enforce_locked, store)
    }

    /// Opens the store at `path` as a member of a cluster. Pass the result to the broker as the
    /// handler of [`SECURITY_KIND`] and then to [`Self::open_replicated`].
    ///
    /// # Errors
    /// Returns [`AuthError::Storage`] if the store cannot be opened.
    pub fn replicated_store(path: &Path) -> AuthResult<Arc<ReplicatedStore>> {
        let store = Arc::new(SecurityStore::open(path).map_err(AuthError::Storage)?);
        Ok(ReplicatedStore::new(store, SECURITY_KIND, REPLICATED))
    }

    /// Like [`Self::open`] on a member of a cluster: keys, rules and policies change on every
    /// member. PII data keys stay on the member that created them.
    ///
    /// # Errors
    /// Same as [`Self::open`].
    pub async fn open_replicated(
        broker: Arc<Broker>,
        enforce_locked: bool,
        cluster: &Arc<ReplicatedStore>,
    ) -> AuthResult<Arc<Self>> {
        let manager = Arc::new(Self::open_store(
            Arc::clone(&broker),
            enforce_locked,
            Arc::clone(cluster.store()),
        )?);
        let memory: Arc<dyn Refresh> = manager.clone();
        cluster
            .attach(&broker, &memory)
            .await
            .map_err(AuthError::Storage)?;
        Ok(manager)
    }

    fn open_store(
        broker: Arc<Broker>,
        enforce_locked: bool,
        store: Arc<SecurityStore>,
    ) -> AuthResult<Self> {
        let audit = AuditChain::new(Arc::clone(&broker));
        let audit_required = store
            .load::<AuditPolicy>(STORE_KEY_AUDIT_POLICY)
            .map_err(AuthError::Storage)?
            == Some(AuditPolicy::Mandatory);
        let egress_policy = store
            .load::<EgressPolicy>(STORE_KEY_EGRESS)
            .map_err(AuthError::Storage)?
            .unwrap_or_else(EgressPolicy::from_env);
        let guardrail_policy = store
            .load::<DataPlaneGuardrailPolicy>(STORE_KEY_GUARDRAILS)
            .map_err(AuthError::Storage)?
            .unwrap_or_else(DataPlaneGuardrailPolicy::from_env);
        let enforce = enforce_locked
            || store
                .load::<bool>(STORE_KEY_ENFORCE)
                .map_err(AuthError::Storage)?
                .unwrap_or(false);

        Ok(Self {
            broker,
            api_keys: ApiKeyStore::with_store(Arc::clone(&store))?,
            jwt_verifier: RwLock::new(None),
            rbac: RbacEngine::with_store(Arc::clone(&store))?,
            audit,
            audit_required: AtomicBool::new(audit_required),
            audit_locked: AtomicBool::new(false),
            egress: Arc::new(EgressFirewall::new(egress_policy)),
            guardrails: Arc::new(DataPlaneGuardrails::new(guardrail_policy)),
            provenance: Arc::new(
                ProvenanceEngine::with_store(Arc::clone(&store))
                    .map_err(|e| AuthError::Storage(e.to_string()))?,
            ),
            privacy: Arc::new(
                PrivacyEngine::with_store(Arc::clone(&store), enforce)
                    .map_err(|e| AuthError::Storage(e.to_string()))?,
            ),
            sandbox: Arc::new(
                ToolSandboxEngine::with_store(Arc::clone(&store)).map_err(AuthError::Storage)?,
            ),
            store: Some(store),
            changing: Mutex::new(()),
            enforce_mode: AtomicBool::new(enforce),
            enforce_locked,
            schema_pii: OnceLock::new(),
        })
    }

    /// Connects the schema registry so every ingress path encrypts schema-declared PII. The first
    /// call wins.
    pub fn set_schema_pii_lookup(&self, lookup: SchemaPiiLookup) {
        let _ = self.schema_pii.set(lookup);
    }

    pub(crate) fn schema_pii_fields(&self, namespace: &str, stream: &str) -> Vec<String> {
        self.schema_pii
            .get()
            .map_or_else(Vec::new, |lookup| lookup(namespace, stream))
    }

    /// Saves a policy. Returns `true` if a cluster applied it here already.
    async fn persist<T: serde::Serialize + Sync>(
        &self,
        key: &'static str,
        value: &T,
    ) -> AuthResult<bool> {
        let edit = Edit::begin(self.store.as_ref(), key)
            .await
            .map_err(AuthError::Storage)?;
        edit.save(value).await.map_err(AuthError::Storage)
    }

    fn saved<T: serde::de::DeserializeOwned>(&self, key: &str) -> Result<Option<T>, String> {
        self.store
            .as_ref()
            .map_or(Ok(None), |store| store.load(key))
    }

    /// Chooses whether an allowed operation must wait until its audit entry is on disk, and is
    /// refused if that fails. Otherwise the saved policy applies, which by default writes entries
    /// in the background.
    pub fn require_audit(&self, required: bool) {
        self.audit_locked.store(required, Ordering::Relaxed);
        if required {
            self.audit_required.store(true, Ordering::Relaxed);
        }
    }

    /// Waits until the audit entries queued so far have been handled.
    pub async fn drain_audit(&self) {
        self.audit.drain().await;
    }

    /// Durable store behind this manager, so tests can make its writes fail.
    #[doc(hidden)]
    #[must_use]
    pub fn store(&self) -> Option<Arc<SecurityStore>> {
        self.store.clone()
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

    /// Returns the shared PII field-level envelope encryption & crypto-shredding engine.
    #[must_use]
    pub fn privacy(&self) -> Arc<PrivacyEngine> {
        Arc::clone(&self.privacy)
    }

    /// Permanently crypto-shreds `subject_id`'s DEK and records a tamper-evident audit entry.
    ///
    /// # Errors
    /// Returns [`PrivacyError::Storage`] if the erasure could not be made durable.
    pub async fn shred_subject_key(
        &self,
        subject_id: &str,
        actor: &str,
    ) -> Result<SubjectKeyStatus, PrivacyError> {
        let status = self.privacy.shred_subject_key(subject_id).await?;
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
        Ok(status)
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
    ///
    /// # Errors
    /// Returns [`AuthError::Storage`] if the policy cannot be persisted.
    pub async fn set_guardrail_policy(
        &self,
        policy: DataPlaneGuardrailPolicy,
        actor: &str,
    ) -> AuthResult<()> {
        let reason = format!(
            "secret_mode={:?}, prompt_injection_mode={:?}, exempt_streams={}",
            policy.secret_mode,
            policy.prompt_injection_mode,
            policy.exempt_streams.len(),
        );
        let _changing = self.changing.lock().await;
        if !self.persist(STORE_KEY_GUARDRAILS, &policy).await? {
            self.guardrails.set_policy(policy).await;
        }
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
        Ok(())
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
    ///
    /// # Errors
    /// Returns [`AuthError::Storage`] if the policy cannot be persisted.
    pub async fn set_egress_policy(&self, policy: EgressPolicy, actor: &str) -> AuthResult<()> {
        let _changing = self.changing.lock().await;
        if !self.persist(STORE_KEY_EGRESS, &policy).await? {
            self.egress.set_policy(policy.clone()).await;
        }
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
        Ok(())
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

    /// Whether an operator-configured administrator credential keeps enforcement on.
    #[must_use]
    pub const fn is_enforcement_locked(&self) -> bool {
        self.enforce_locked
    }

    /// Enables or disables strict enforcement mode. The choice survives restarts.
    ///
    /// Callers must authenticate the administrator first: the HTTP API only accepts this from a
    /// caller that has just proven a global administrator credential.
    ///
    /// # Errors
    /// Returns [`AuthError::LockedOut`] when switching off enforcement that the operator locked,
    /// and [`AuthError::Storage`] if the flag cannot be persisted.
    pub async fn set_enforce_mode(&self, enforce: bool, actor: &str) -> AuthResult<()> {
        if !enforce && self.enforce_locked {
            return Err(AuthError::LockedOut(
                "enforcement is required while an administrator credential is configured"
                    .to_owned(),
            ));
        }
        let _changing = self.changing.lock().await;
        if !self.persist(STORE_KEY_ENFORCE, &enforce).await? {
            self.enforce_mode.store(enforce, Ordering::SeqCst);
        }
        self.audit
            .append(
                actor,
                "enforce.update",
                "default",
                "security",
                "",
                "applied",
                if enforce { "enabled" } else { "disabled" },
            )
            .await;
        Ok(())
    }

    /// Returns counters of the audit writer.
    #[must_use]
    pub fn audit_stats(&self) -> AuditStats {
        let timing = audit_timing();
        AuditStats {
            policy: self.audit_policy(),
            queue_capacity: DEFAULT_AUDIT_QUEUE_CAPACITY,
            max_batch_size: DEFAULT_AUDIT_MAX_BATCH,
            batches_committed: timing.batches,
            entries_committed: timing.locks,
            queue_rejected: timing.refused,
            write_failures: timing.failures,
        }
    }

    /// Whether an operation waits for its audit entry.
    #[must_use]
    pub fn audit_policy(&self) -> AuditPolicy {
        if self.audit_required.load(Ordering::Relaxed) {
            AuditPolicy::Mandatory
        } else {
            AuditPolicy::BestEffort
        }
    }

    /// Changes the audit policy. The choice survives restarts.
    ///
    /// # Errors
    /// Returns [`AuthError::LockedOut`] when relaxing a policy that the configuration demands, and
    /// [`AuthError::Storage`] if the choice cannot be saved.
    pub async fn set_audit_policy(&self, policy: AuditPolicy, actor: &str) -> AuthResult<()> {
        let mandatory = policy == AuditPolicy::Mandatory;
        if !mandatory && self.audit_locked.load(Ordering::Relaxed) {
            return Err(AuthError::LockedOut(
                "the configuration of this broker requires a durable audit".to_owned(),
            ));
        }
        let _changing = self.changing.lock().await;
        if !self.persist(STORE_KEY_AUDIT_POLICY, &policy).await? {
            self.audit_required.store(mandatory, Ordering::SeqCst);
        }
        self.audit
            .append(
                actor,
                "audit_policy.update",
                "default",
                "security",
                "",
                "applied",
                if mandatory {
                    "mandatory"
                } else {
                    "best_effort"
                },
            )
            .await;
        Ok(())
    }

    /// Configures the HS256 JWT verifier.
    pub async fn set_jwt_verifier(&self, verifier: JwtVerifier) {
        *self.jwt_verifier.write().await = Some(verifier);
    }

    /// Issues a new API key, audits creation, and emits a `_sys.metadata.changes` event.
    ///
    /// # Errors
    /// Returns [`AuthError::InvalidPolicy`] for an empty subject and [`AuthError::Storage`] if
    /// the key cannot be persisted.
    pub async fn create_api_key(
        &self,
        principal: Principal,
        expires_at_ns: i64,
        actor: &str,
    ) -> AuthResult<(String, ApiKeyRecord)> {
        if principal.subject.trim().is_empty() {
            return Err(AuthError::InvalidPolicy(
                "API key subject cannot be empty".to_owned(),
            ));
        }
        let (token, record) = self.api_keys.create_key(principal, expires_at_ns).await?;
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
        Ok((token, record))
    }

    /// Revokes an API key by `key_id`.
    ///
    /// # Errors
    /// Returns [`AuthError::LockedOut`] for the last global administrator key of an enforcing
    /// broker without a configured administrator credential, and [`AuthError::Storage`] if the
    /// revocation cannot be persisted.
    pub async fn revoke_api_key(&self, key_id: &str, actor: &str) -> AuthResult<bool> {
        if self.is_enforcing() && !self.enforce_locked {
            let (target, others): (Vec<_>, Vec<_>) = self
                .api_keys
                .list_keys()
                .await
                .into_iter()
                .filter(|r| is_live(r) && r.principal.is_global_admin())
                .partition(|r| r.key_id == key_id);
            if !target.is_empty() && others.is_empty() {
                return Err(AuthError::LockedOut(
                    "this is the last administrator key; issue another one first".to_owned(),
                ));
            }
        }
        let revoked = self.api_keys.revoke_key(key_id).await?;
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
        Ok(revoked)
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
        self.open_session(authorization_header, mtls_subject)
            .await
            .map(|session| session.principal)
    }

    /// Like [`Self::authenticate`], keeping what [`Self::is_session_active`] needs.
    ///
    /// `mtls_subject` must come from a proxy the caller has already verified: this method has no
    /// way to tell a certificate subject from a header that any client can type.
    ///
    /// # Errors
    /// Returns [`AuthError::Unauthenticated`], [`AuthError::InvalidCredential`], or [`AuthError::Expired`].
    pub async fn open_session(
        &self,
        authorization_header: Option<&str>,
        mtls_subject: Option<&str>,
    ) -> AuthResult<Session> {
        if let Some(auth) = authorization_header {
            let token = auth
                .strip_prefix("Bearer ")
                .or_else(|| auth.strip_prefix("bearer "))
                .unwrap_or(auth)
                .trim();

            if token.starts_with("chk_ak_") {
                let record = self.api_keys.verify_record(token).await?;
                return Ok(Session {
                    principal: record.principal,
                    key_id: Some(record.key_id),
                    expires_at_ns: record.expires_at_ns,
                });
            }
            if token.contains('.') {
                let guard = self.jwt_verifier.read().await;
                let verifier = guard.as_ref().ok_or_else(|| {
                    AuthError::InvalidCredential("JWT verifier not configured".to_owned())
                })?;
                let (principal, exp) = verifier.verify_until(token)?;
                return Ok(Session {
                    principal,
                    key_id: None,
                    expires_at_ns: i64::try_from(exp)
                        .unwrap_or(i64::MAX)
                        .saturating_mul(1_000_000_000),
                });
            }
            return Err(AuthError::InvalidCredential(
                "unrecognized Authorization credential format".to_owned(),
            ));
        }

        if let Some(subj) = mtls_subject
            && let Some(p) = principal_from_mtls_subject(subj)
        {
            return Ok(Session::permanent(p));
        }

        if !self.is_enforcing() {
            return Ok(Session::permanent(Principal::anonymous()));
        }

        Err(AuthError::Unauthenticated(
            "missing Authorization bearer token or mTLS client identity".to_owned(),
        ))
    }

    /// Whether the credential behind `session` is still accepted.
    pub async fn is_session_active(&self, session: &Session) -> bool {
        if session.expires_at_ns > 0 && now_ns() >= session.expires_at_ns {
            return false;
        }
        if session.principal.auth_method == "anonymous" && self.is_enforcing() {
            return false;
        }
        match &session.key_id {
            Some(id) => self.api_keys.is_active(id).await,
            None => true,
        }
    }

    /// Authorizes reading a whole stream, auditing denials only.
    ///
    /// # Errors
    /// Returns [`AuthError::NamespaceViolation`] or [`AuthError::Forbidden`].
    pub async fn authorize_stream_read(
        &self,
        principal: &Principal,
        namespace: &str,
        stream: &str,
    ) -> AuthResult<()> {
        if !self.is_enforcing() && principal.auth_method == "anonymous" {
            return Ok(());
        }
        let res = self
            .rbac
            .authorize_stream_read(principal, namespace, stream)
            .await;
        if let Err(err) = &res {
            self.audit
                .append(
                    &principal.subject,
                    "subscribe",
                    namespace,
                    stream,
                    "",
                    "deny",
                    &err.to_string(),
                )
                .await;
        }
        res
    }

    /// Authorizes `principal` for `req`, auditing denials only.
    ///
    /// # Errors
    /// Returns [`AuthError::NamespaceViolation`] or [`AuthError::Forbidden`].
    pub async fn authorize_quietly(
        &self,
        principal: &Principal,
        req: &AuthzRequest<'_>,
    ) -> AuthResult<()> {
        if !self.is_enforcing() && principal.auth_method == "anonymous" {
            return Ok(());
        }
        let res = self.rbac.authorize(principal, req).await;
        if res.is_err() {
            let _ = self.audit_decision(principal, req, &res).await;
        }
        res
    }

    /// Whether `principal` holds a permission, without recording the answer. For filtering lists;
    /// use [`Self::authorize_quietly`] to guard an operation.
    pub async fn is_permitted(&self, principal: &Principal, req: &AuthzRequest<'_>) -> bool {
        self.rbac.authorize(principal, req).await.is_ok()
    }

    async fn audit_decision(
        &self,
        principal: &Principal,
        req: &AuthzRequest<'_>,
        res: &AuthResult<()>,
    ) -> AuthResult<()> {
        let (outcome, reason) = match res {
            Ok(()) => ("allow", String::new()),
            Err(e) => ("deny", e.to_string()),
        };
        self.audit
            .append_checked(
                &principal.subject,
                &format!("{:?}", req.action).to_ascii_lowercase(),
                req.namespace,
                req.stream,
                req.event_type,
                outcome,
                &reason,
                self.audit_required.load(Ordering::Relaxed),
            )
            .await
            .1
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
        let audit = self.audit_decision(principal, req, &res).await;
        if self.audit_required.load(Ordering::Relaxed) {
            return res.and(audit);
        }
        res
    }

    /// Live Policy-as-Events: upserts an [`AclRule`] in-place (zero restart), publishes to
    /// `_sys.policies`, emits `_sys.metadata.changes`, and appends to `_sys.audit.security`.
    ///
    /// # Errors
    /// Returns [`AuthError::InvalidPolicy`] if `rule.id` is empty, and [`AuthError::Storage`] if
    /// the rule cannot be persisted.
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
        self.rbac.upsert_rule(rule.clone()).await?;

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
    ///
    /// # Errors
    /// Returns [`AuthError::Storage`] if the deletion cannot be persisted.
    pub async fn delete_policy(
        &self,
        policy_id: &str,
        actor: &str,
        reason: &str,
    ) -> AuthResult<bool> {
        let removed = self.rbac.delete_rule(policy_id).await?;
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
        Ok(removed)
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
