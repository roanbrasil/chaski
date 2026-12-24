//! Chaski Security, Authentication, RBAC/ACL, Tamper-Evident Audit, and Live Policy-as-Events.
//!
//! - **`AuthN`:** Salted API keys (`chk_ak_*`), HS256 JWT verification/minting, and mTLS/SPIFFE
//!   identity extraction with broker-verified `sender` stamping.
//! - **`AuthZ`:** Namespace isolation, RBAC, **per-event-type publish ACLs** (preventing autonomous
//!   agents from forging `approval.decided` or writing to `_sys.*`), and wildcard event-type
//!   subscription filtering.
//! - **Tamper-Evident Audit:** Hash-chained `_sys.audit.security` stream + cryptographic
//!   verification (`verify_audit_chain`).
//! - **Event-Driven Governance:** `_sys.metadata.changes` catalog stream and zero-restart
//!   **Live Policy-as-Events** (`_sys.policies`).

pub mod audit;
pub mod egress;
pub mod error;
pub mod governance;
pub mod guardrails;
pub mod identity;
pub mod ingest;
mod mac;
pub mod manager;
pub mod mandate;
pub mod privacy;
pub mod provenance;
pub mod rbac;
pub mod replicated;
pub mod sandbox;
pub mod sealed_store;
pub mod store;

pub use audit::{
    AuditChain, AuditEntry, AuditPolicy, AuditStats, AuditVerifyReport, GENESIS_HASH,
    SECURITY_AUDIT_STREAM, verify_audit_chain,
};
pub use egress::{
    EgressFirewall, EgressPolicy, EgressViolation, ValidatedTarget, check_outbound_url,
    host_matches_pattern, is_forbidden_ip, outbound_client,
};
pub use error::{AuthError, AuthResult};
pub use governance::{
    METADATA_CHANGES_STREAM, MetadataChangeEvent, POLICIES_STREAM, PolicyChangeKind, PolicyEvent,
    metadata_change, publish_metadata_change, publish_policy_event,
};
pub use guardrails::{
    DataPlaneGuardrailPolicy, DataPlaneGuardrails, GuardrailMode, GuardrailScanResult,
    GuardrailStatsSnapshot, GuardrailViolation, SecretKind, detect_prompt_injections,
    scan_and_redact_secrets,
};
pub use identity::{
    ApiKeyRecord, ApiKeyStore, BROKER_IDENTITY_HEADERS, JwtClaims, JwtVerifier, Principal,
    PrincipalKind, principal_from_mtls_subject, stamp_verified_sender, strip_forged_identity,
};
pub use ingest::IngestError;
pub use mac::{constant_time_eq, hmac_sha256, hmac_sha256_hex};
pub use manager::{SECURITY_KIND, SchemaPiiLookup, SecurityManager, Session};
pub use mandate::{
    CommerceAgreement, CommerceMandate, EvidenceBundle, verify_agreement_against_mandate,
    verify_mandate,
};
pub use privacy::{
    DecryptSummary, ENVELOPE_ALG, ENVELOPE_MARKER, PII_ENCRYPTED_HEADER, PII_FIELDS_HEADER,
    PII_SUBJECT_HEADER, PrivacyEngine, PrivacyError, SHREDDED_PLACEHOLDER, STRING_ENVELOPE_PREFIX,
    SubjectKeyStatus, extract_pii_fields_from_json_schema,
};
pub use provenance::{
    AgentPublicKeyRecord, DELEGATION_CHAIN_HEADER, DelegationLink, EFFECTIVE_SCOPES_HEADER,
    ProvenanceEngine, ProvenanceError, ProvenanceVerification, SIGNATURE_HEADER, SIGNER_HEADER,
    VERIFIED_PROVENANCE_HEADER, canonical_delegation_bytes, canonical_event_signing_bytes,
    sign_delegation_link, sign_event_envelope,
};
pub use rbac::{
    AclRule, Action, AuthzRequest, Effect, RbacEngine, filter_event_type, matches_glob,
};
pub use replicated::{Edit, Refresh, ReplicatedStore};
pub use sandbox::{
    ParamPredicate, PredicateAction, PredicateOp, ToolDecision, ToolEvaluationRequest,
    ToolSandboxEngine, ToolSandboxPolicy,
};
pub use sealed_store::SealedStore;
pub use store::SecurityStore;
